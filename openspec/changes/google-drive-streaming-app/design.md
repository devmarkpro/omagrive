# Design

## Context

See `proposal.md` for motivation and the five capability specs under `specs/` for observable behavior.

This machine runs Omarchy Linux with Folio as the default file manager (`folio.desktop`), `fuse3` 3.18.3, Qt 6, and Go 1.27.4. Verified environment constraints shaping this design:

- Folio launches files via GLib MIME defaults, and `application/x-desktop` is bound to `libreoffice-writer.desktop`. Standard `.desktop` web shortcuts would open as raw INI text in LibreOffice.
- Folio deletes files via `g_file_trash`. Without a `.Trash-$UID` directory (`0700`, owned by user) on the FUSE mount, GLib copies trashed files across filesystems into `~/.local/share/Trash/files/`, which would download multi-gigabyte uncached files just to delete them.
- Folio's v1 plugin API supports sidebar sections/places, right-click actions, and Columns-view detail rows (2-second timeout), with no per-file overlay emblems in Grid or List view. Folio translates labels, notices, and errors from plugin catalogs, but does **not** translate detail row values.
- Google treats full read/write Drive scope (`https://www.googleapis.com/auth/drive`) as a Restricted Scope. Personal Gmail OAuth projects left in "Testing" mode expire refresh tokens after 7 days even for listed test users, so users must set their personal Google Cloud OAuth consent screen to **In production** and click through the unverified-app warning.

## Goals / Non-Goals

**Goals:**
- Keep all heavy systems logic (FUSE3, SQLite, Google Drive API v3, OAuth2, offline pinning, CLI, and Folio integration) in Go, leaving C++ strictly to the thin ~250-line Qt Quick GUI shell (`omagdrive`) faithful to `omarchy-make-app`.
- Isolate the FUSE3 mount and background sync engine in `omagdrive-daemon` managed by `systemd --user` so closing or restarting the GUI never unmounts `~/GoogleDrive`.
- Guarantee eviction-immune "Keep Downloaded" storage, free-disk safety, per-account isolation, and offline reboot browsing across the full indexed Drive tree.
- Validate kernel/Folio/editor assumptions up front with targeted spikes (`§0`) before locking down fragile implementations.

**Non-Goals:**
- Multi-account simultaneous mounts in v1 (single active account at a time, with per-account storage namespaces so switching accounts never mixes state).
- Shared Drives (`teamDrives`) sync in v1 (My Drive only first; Shared Drives can follow using per-drive change tokens).
- Per-file status emblems in Folio Grid/List views (blocked on Folio's v1 plugin API).
- Partial-file write hydration in v1 (editing a partially cached file downloads the full file first; `O_TRUNC` / full overwrites skip downloading).
- Live per-file transfer table in the GUI and in-Folio Trash restore in v1 (GUI shows pending download/upload counts; trashed items are restored on `drive.google.com`).
- Packaging recipe submission to `omacom/omarchy-pkgs` during initial local build (`cmake --install build --prefix ~/.local` covers local install first).

## Decisions

### 1. Three-binary split from one repository (Go daemon + Go CLI + thin C++/Qt Quick GUI)

```mermaid
flowchart LR
    Folio["Folio File Manager"] -->|POSIX I/O| Mount["~/GoogleDrive (FUSE3)"]
    Folio -->|Absolute path exec| CTL["omagdrive-ctl (Go)"]
    GUI["OmaGDrive GUI (C++/Qt Quick)"] -->|JSON-RPC + subscribe| Sock["UNIX Socket"]
    GUI -.->|CLI args execv| CTL
    CTL -->|JSON-RPC| Sock
    Sock --> Daemon["omagdrive-daemon (Go)"]
    Mount --> Daemon
    Daemon --> DB["SQLite WAL (index.db)"]
    Daemon --> Blobs["blobs/<node_id>"]
    Daemon -->|HTTPS / Drive API v3| GDrive["Google Drive"]
```

- **Decision:** Build three compiled binaries from one repository via CMake:
  1. `omagdrive-daemon` (Go, `daemon/cmd/omagdrive-daemon`): FUSE3 (`hanwen/go-fuse/v2/fs`), pure-Go SQLite (`modernc.org/sqlite`), Google Drive API v3 (`google.golang.org/api/drive/v3` + `golang.org/x/oauth2`), UNIX socket IPC server.
  2. `omagdrive-ctl` (Go, `daemon/cmd/omagdrive-ctl`): all headless CLI subcommands (`status`, `pin`, `unpin`, `link`, `open-doc`, `sync`, `pause`, `resume`, `folio poll|details|pin|unpin|link`, `--help`, `--version`). Folio invokes `omagdrive-ctl` directly by configured absolute path with ~2ms startup and zero Qt/QPA overhead.
  3. `omagdrive` (C++ / Qt Quick, `src/`): thin Omarchy GUI shell (`QGuiApplication`, untouched shared `theme.{h,cpp}` and `translator.{h,cpp}`, `IpcClient`, `Backend`, `Main.qml`). Before constructing `QGuiApplication`, `src/main.cpp` checks `argv[1]`: only when it is a CLI subcommand (not `"open"` and not starting with a Qt runtime flag such as `-platform`, `-style`, `-qmljsdebugger`, or `-reverse`) does it `execv` sibling `omagdrive-ctl` resolved from `/proc/self/exe`'s directory, keeping CLI UX unified under `omagdrive <cmd>` without breaking offscreen Qt flags or maintaining CLI logic in C++.
- **Rationale:** Gives Mark Go for ~90% of the codebase while preserving 100% native Omarchy GUI look, live theme/rounding/i18n, and `omarchy agent look app` testing. Eliminates shell wrappers in Folio and QPA startup latency under Folio's 2-second details timeout.
- **Alternatives considered:**
  - *Pure C++ (`libfuse3` + `libcurl`):* 2-3x concurrency/memory bug surface.
  - *Go/Rust GUI (Fyne, Wails, `cxx-qt`, `iced`):* Loses `omarchy-make-app` shared `Theme`/`Translator`/offscreen harness or adds heavy FFI/build complexity.
  - *`rclone mount` + `rclone rc`:* Lacks eviction-immune pinning, offline reboot directory tree, safe per-file local eviction, and `fileId`-preserving atomic renames.

### 2. Per-account SQLite WAL index and single-directory blob store

- **Decision:** Namespace daemon state per Google account (`~/.local/share/omagdrive/<account-id>/`, keyed by `about.get?fields=user(permissionId,emailAddress)`):
  - `index.db` (SQLite WAL mode, single writer connection + reader pool, schema versioned with `PRAGMA user_version`; pass `_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_pragma=foreign_keys(1)` in the `modernc.org/sqlite` DSN, plus `_pragma=query_only(1)` on the reader pool so every pooled connection inherits them):
    - `nodes`: `node_id` (INTEGER PK, equals FUSE inode; explicitly reserve and insert `node_id = 1` for the My Drive root row on DB creation before any child row can auto-increment), `parent_id` (FK -> `nodes.node_id`), `drive_id` (TEXT UNIQUE, nullable for local-only offline creates), `drive_name`, `local_name`, `mime_type`, `size`, `mtime`, `can_edit`, `can_download`, `can_trash` (from `capabilities.canTrash`), `base_revision_id`, `base_md5` (revision local copy was hydrated from), `remote_revision_id`, `remote_md5`, `remote_changed` (bool), `is_dir`, `is_workspace_stub`, `web_view_link`, `direct_pin` (bool; inherited pins are never materialized onto descendants, computed via ancestor walk/in-memory cache), `dirty` (bool), `generation` (int, incremented on local writes to invalidate in-flight uploads), `trashed` (bool), `last_accessed` (batched in memory, flushed periodically). Indexes: `UNIQUE(parent_id, local_name)`, `UNIQUE(drive_id)`, index on `last_accessed`.
    - `chunks`: `(node_id, chunk_index)` tracking present 4 MiB aligned blocks.
    - `upload_queue`: durable pending ops (`create`, `update`, `rename`, `move`, `trash`, `utimens`) referencing `node_id` (resolving `drive_id` at execution time so child creates wait on parent creates), plus persisted `resumable_uri` (surviving restarts for `308` resume) and `op_generation`.
    - `sync_state`: `start_page_token`, `paused`, `auth_error`, `low_disk`, `state_gen` (monotonic counter for Folio refresh).
  - Single blob directory `~/.local/share/omagdrive/<account-id>/blobs/<node_id>` (sparse files):
    - Effective pin state is computed from `direct_pin` / ancestor walk; whole-blob eviction targets non-pinned, clean, closed blobs (`!effectively_pinned && !dirty && open_handles == 0`). Whenever aggregate clean unpinned cache usage still exceeds the streaming cache limit after evicting closed blobs (whether from one oversized open file or multiple open, clean, unpinned files contributing together), previously read clean chunks across those open files are reclaimed in LRU order via sliding-window hole-punching (`FALLOC_FL_PUNCH_HOLE`) while keeping open handles intact. Once handles close, remaining cached chunks are retained while aggregate usage is within the limit and evicted in LRU order only as needed to meet the limit. Unsynced dirty edits are excluded from eviction and allowed to temporarily exceed the cap until uploaded. Collapsing `pinned/` and `stream/` into one directory removes cross-directory rename crash hazards while keeping identical eviction immunity.
    - When a node transitions to `trashed = 1` or `removed = true`, clear `direct_pin` and delete its local `blobs/<node_id>` once no dirty upload is pending so trashing large pinned files reclaims local disk space.
    - Crash ordering: write blob bytes -> `fsync` blob -> commit SQLite transaction. Startup reconciles orphan blobs or stale DB chunk rows.
    - Cache accounting uses actual allocated blocks (`st_blocks * 512`), not logical file size, because blobs are sparse.
- **Name stability & POSIX escaping:**
  - Duplicate Drive names in the same folder are allocated persistently: first-seen item keeps the plain name, newcomers receive the lowest unused suffix (`name (2).ext`), and existing items never swap local paths. Local creates or renames onto a literal name preserve exact user intent; collisions between a Doc `Report` (`.gdoc`) and a literal `Report.gdoc` use the same persistent suffix allocator.
  - Drive names containing `/`, `.`, `..`, or exceeding 255 bytes are escaped deterministically (mapping `/` to `∕` U+2215 and truncating with a short hash suffix) while preserving `drive_name` as the Drive source of truth.

### 3. Metadata crawl, Drive API v3 sync, and conflict handling

- **Decision:** On initial sign-in, acquire `changes.getStartPageToken` and fetch `files.get("root", fields="id")` first (Drive `parents` arrays carry the opaque root ID, never the `"root"` alias), then run a background paginated `files.list` crawl (`trashed = false`, trimmed `fields=`). Because Drive leaves descendants of trashed folders `trashed = false` and returns pages out of parent order, stage crawled items and insert topologically starting from `root.id`, discarding unreachable orphans and trashed subtrees without downloading file bytes. Subsequent incremental updates poll `changes.list` every 30-60 seconds with idle backoff (a justified exception to Omarchy's never-poll rule because `changes.watch` requires a public HTTPS webhook).
  - Filter out shared-with-me changes whose ancestor chain does not reach My Drive root, and trigger a subtree crawl (`'<folderId>' in parents`) whenever `changes.list` attaches a previously unindexed folder into My Drive.
  - Treat Drive shortcuts (`application/vnd.google-apps.shortcut`), including shortcuts targeting folders, as `.glink` web stubs (never directory nodes) to avoid graph cycles and multi-parent traversal issues, and store the deterministic JSON stub byte length in `nodes.size`.
  - Handle `removed=true` (hard delete or lost access) separately from `trashed=true`, committing the new page token in the same SQLite transaction as the applied changes.
  - Applying a remote change to a `dirty` node never overwrites its blob or `base_revision_id`/`base_md5`; it only sets `remote_changed = 1`.
  - Before committing a dirty upload, check remote `headRevisionId`/`md5Checksum` against `base_revision_id`/`base_md5`. If changed remotely, upload the local blob as `<stem> (conflict YYYY-MM-DD HHMM)<ext>` and refresh the original from remote.
  - Token-bucket pacer with jittered backoff parses `403` error reasons: retry `rateLimitExceeded`/`userRateLimitExceeded`, but mark `insufficientFilePermissions`, `cannotDownloadAbusiveFile`, and `downloadQuotaExceeded` terminal for that item.
  - Verify `md5Checksum` after every full hydration download.
  - Interactive FUSE reads take priority over background pin hydration; `paused` halts uploads, change polling, and pin hydration without blocking interactive reads.
  - Free-disk guard checks `statfs` before pinning (refusing above available space minus a 2 GiB safety reserve) and pauses hydration at a 1 GiB low-water mark (`ENOSPC` handled explicitly).

### 4. FUSE3 semantics (`hanwen/go-fuse/v2/fs`)

- **Decision:** Use `hanwen/go-fuse/v2/fs` inode-tree API with `StableAttr{Ino: node_id}` backed by SQLite, mounted with `fsname=omagdrive,subtype=omagdrive` at hardcoded `~/GoogleDrive` for v1 (creating it if absent; refusing to mount if non-empty).
  - **Timeouts & page cache:** Short entry/attr TTLs (e.g. 1-5s), negative entry timeout 0 while initial crawl is in progress; avoid `direct_io` (keeps `mmap` working); call `NotifyContent` when remote file content updates, `NotifyDelete` on remote deletes, and `NotifyEntry` when dropping cached dentries, always from the sync goroutine (never inside a FUSE handler) and only when the `*fs.Inode` is currently live in `go-fuse`'s in-memory tree (never instantiating forgotten inodes to invalidate them; treat benign `ENOENT` returns as normal when a dentry is not cached). Verified in Spike 0.1 (`spikes/S01-fuse-notify-inotify.md`): `NotifyContent` immediately invalidates kernel page cache and `NotifyDelete` evicts the dentry and emits `IN_DELETE_SELF` on file-level watches, while Linux FUSE does not synthesize parent-directory `inotify` `IN_CREATE`/`IN_MODIFY`/`IN_DELETE` events (open folder views refresh on directory re-read or `F5`).
  - **`st_blocks`, live size, & permissions:** Report `st_blocks = ceil(size/512)` even for online-only files so `cp`/backup heuristics do not misread them as all-zero sparse files. When a node is `dirty` or has open write handles, `GetAttr` reports the live local blob `size` and `mtime` rather than pre-edit remote metadata. Expose `can_edit=false` files as `0444` rejecting writes with `EACCES`, and reject `unlink`/trash up front with `EACCES` when `can_trash=false`.
  - **Unsupported ops errno table:** `chmod`/`chown` return success as no-ops (keeps `cp -p`/`rsync -a` working); `utimens` queues `modifiedTime` patch; xattrs return `ENOTSUP`; symlinks, hardlinks, and `mknod` return `EPERM`; local `flock` supported in-kernel.
  - **Reads & offline behavior:** 4 MiB aligned HTTP `Range` fetches with single-flight coalescing; 5-second connect timeout plus sticky offline backoff so consecutive offline reads fail fast with `EIO`.
  - **Writes & uploads:** `O_TRUNC` / `truncate(0)` write locally without downloading old bytes first; partial edits on uncached/partial files download the full file first (returning `EIO` if offline). Per Spike 0.4 (`spikes/S04-editor-save-syscalls.md`), `Open(O_WRONLY)` without `O_TRUNC` or `Write` (such as GLib's writability probe in `gio save`) must not mark the node dirty or trigger pre-write hydration; only actual `Write`, `O_TRUNC`, or `Setattr(size)` does. Uploads enqueue on last `Release` with short debounce (1-2s, preventing transient pre-rename temp files like `QSaveFile`'s `<name>.<6chars>` from uploading), carrying `generation` so concurrent edits restart in-flight uploads cleanly.
  - **Atomic editor saves & temp junk (verified in Spike 0.4, `spikes/S04-editor-save-syscalls.md`):**
    - Identity rule (non-directory nodes only, matching `go-fuse/v2/fs` inode move and `gio save` handles kept open across `Rename`): on `Rename(src, dst)` where both are non-directory nodes and `dst` has a `drive_id`:
      - When `src` is a **local-only (`drive_id == NULL`) or `dirty` node** (atomic editor save with a complete local blob): **keep `src_node_id` (and `blobs/<src_node_id>`) alive** as the surviving row, increment `src_node_id`'s `generation`, transfer `dst`'s `drive_id`, `base_revision_id`, `base_md5`, `direct_pin`, and `web_view_link` onto `src_node_id`, cancel any pending debounced create for `src` (or queue `trashed=true` for `src`'s old `drive_id` if already uploaded), and retire `dst_node_id`. If a Drive `create` for `src` was already in flight when `Rename` superseded it, the worker detects the `op_generation` mismatch on completion, leaves the surviving row's transferred `drive_id` untouched, and queues `trashed=true` (never `files.delete`, `INV-DATA-01`) for the stray newly-created Drive ID.
      - When `src` is a **clean Drive-backed node** (`drive_id != NULL && !dirty`, which may be uncached or partially cached): never enqueue a content upload from an uncached/partial blob; keep `src_node_id` and `src`'s `drive_id`, queue a metadata-only remote rename/move of `src` to `dst`'s parent/name plus `trashed=true` for `dst`'s old `drive_id` (preserving `direct_pin` if `dst` was pinned and queuing hydration if needed), and retire `dst_node_id`.
      - Handle Linux `renameat2` flags (`RENAME_NOREPLACE` -> `EEXIST`, `RENAME_EXCHANGE` -> `EINVAL`).
    - Directory overwrite: POSIX only permits overwriting an empty directory `dst`. Keep `src`'s `drive_id` intact so every child of `src` stays under its live remote parent, move/rename `src` remotely to `dst`'s parent and name, and queue a remote emptiness check before trashing `dst`. Immediately before trashing `dst`, the worker verifies `dst` has zero non-trashed remote children; if another client added children remotely, the worker never trashes `dst`, syncs `dst`'s remote children back into `index.db`, renames `src` to `<name> (conflict YYYY-MM-DD HHMM)` so both folders remain intact, and surfaces a conflict notice.
    - Closed-temp-file rename (`QSaveFile` `<name>.<6chars>`, which closes before `Rename`, as well as any already-closed local temp file): if `Rename(src, dst)` renames an already-closed (`open_handles == 0`) **local-only (`drive_id == NULL`) or already-dirty** file (which carries complete local content) onto a non-ignored filename, mark the surviving node `dirty`, cancel any pending create for `src`, and enqueue content upload immediately. Renaming a clean Drive-backed `src` to a new name without overwrite queues a metadata-only remote rename without downloading or re-uploading content.
    - Rename-away reattach (`nvim` `target.txt -> target.txt~`, `create target.txt`, `unlink target.txt~`): restrict reattachment strictly to the rename-away save path where a Drive-backed file is renamed to an ignored backup filename (such as `*~`). Stash the original `drive_id`/revisions/pin metadata in a short-window (10s) reattach table, keep the ignored `*~` backup local-only, reattach on `CREATE` of the original path within the window, and never queue a Drive trash when that ignored backup is unlinked. Ordinary `unlink` (`rm`) never populates the reattach table: an unlinked file always queues `trashed=true` (`INV-DATA-01`), and a newly created file at the same path remains a distinct Drive file.
    - Ignore/delay transient editor junk (`.swp`, `.swx`, `4913`, `*~`, `.~lock.*#`, `.goutputstream-*`, `lu*.tmp`) locally without uploading.
  - **Virtual `.Trash-$UID` & `unlink` (verified in Spike 0.2, `spikes/S02-gio-trash-fuse.md`):** Expose `.Trash-$UID` (`0700`, owned by current uid/gid) with `files/` (`0700`) and `info/` (`0700`) at mount root (leaving `.Trash` absent). Back `.Trash-$UID/info/` as a real local-only directory supporting `O_CREAT|O_EXCL` collision checks (`EEXIST`), GLib temporary filenames (`*.trashinfo.<6CHARS>`), `Setattr` (`chmod`), atomic `Rename` overwrite, `Read`, and `Unlink` without uploading to Drive. Renaming into `.Trash-$UID/files/` and shell `unlink`/`rm` both check `can_trash` and queue Drive `trashed=true` via `upload_queue` without downloading bytes; deleting inside `.Trash-$UID/files/` only forgets locally (never calls `files.delete`). Restore in v1 is via `drive.google.com`.
  - **Google Workspace stubs:** Docs (`.gdoc`), Sheets (`.gsheet`), Slides (`.gslides`), and other Workspace types / Drive shortcuts (`.glink`) report exact JSON byte length in `GetAttr`, reject `Write`, `Truncate`, `Rename(tmp, stub)`, and incompatible extension renames (`Report.gdoc` -> `Report.docx`) with `EACCES`/`EPERM`, while allowing same-extension rename, move, and trash.

### 5. Local UNIX socket IPC, OAuth state, Folio plugin, and `systemd --user`

- **IPC (`$XDG_RUNTIME_DIR/omagdrive/daemon.sock`, `0700` dir):** Newline-delimited JSON-RPC carrying `protocol_version` in `status` (GUI offers daemon restart on mismatch), machine-readable `sync_state` and `error_code` enums (translated live in QML via `qsTr()` so `--language da` works without stale English strings), and byte sizes in all payloads (UI formats GiB). `subscribe` uses a dedicated socket connection backed by a per-subscriber writer goroutine that sends a full initial state snapshot on connect; if its bounded event channel overflows, stale intermediate events are dropped and a non-blocking `dirty` signal channel wakes the writer goroutine as soon as the socket becomes writable and the queue drains, immediately delivering one coalesced full state snapshot without requiring another state change or polling.
- **OAuth & config isolation:** Daemon is the sole writer. Non-secret settings live in `~/.config/omagdrive/config.json`; OAuth client secret and tokens live in `~/.local/state/omagdrive/credentials.json` and `token.json` (`0600` atomic write, never logged in IPC/debug output). Single OAuth flow in flight strictly bound to `127.0.0.1:0` with cryptographic random `state` + PKCE `code_verifier` validation and 5-minute timeout; sign-out calls Google's revoke endpoint best-effort when online.
- **Folio plugin (`folio-plugin/` installed to `${CMAKE_INSTALL_DATADIR}/folio/plugins/omagdrive/`):**
  - `manifest.json` is generated via `configure_file` with the absolute path to `${CMAKE_INSTALL_FULL_BINDIR}/omagdrive-ctl` (no shell wrappers, no PATH fragility).
  - Sidebar presentation (locked in by Spike 0.3, `spikes/S03-folio-mount-and-thumbnails.md`): Folio 0.8.4 automatically lists every non-hidden top-level folder in `$HOME` (including `~/GoogleDrive`) under **Home** and excludes non-`/dev/*` FUSE mounts from **Devices**. Therefore `manifest.json` omits `section` and `view` and `folio poll` decorates the existing row via `places` (`{"places": [{"path": "~/GoogleDrive", "icon": "omagdrive.svg", ...}]}`).
  - `omagdrive-ctl folio poll` exits `0` even when the daemon is down, emitting `"actions": []` plus `places` with `"status": "stopped"` and `"tone": "quiet"` when `~/GoogleDrive` exists (or `{}` when `~/GoogleDrive` does not exist), and emits a monotonic `state_gen` field so Folio refreshes Columns details on transitions.
  - `omagdrive-ctl folio pin|unpin|link` emit English strings/template arrays for Folio's own catalog translation (`folio-plugin/i18n/{en,da}.json`), returning immediately once pin/unpin is queued.
  - `omagdrive-ctl folio details <path>` exits `0` (`[]` when daemon down) and translates detail `value` strings in Go using `FOLIO_LANGUAGE` (`da-DK` -> `da` -> `en`) in <10ms.
  - Custom MIME XML (`share/mime/packages/omagdrive.xml`) registers `application/x-omagdrive-{gdoc,gsheet,gslides,glink}` with **no** `sub-class-of` JSON/text, paired with `omagdrive-open.desktop` (`NoDisplay=true`, `Exec=${CMAKE_INSTALL_FULL_BINDIR}/omagdrive-ctl open-doc %f`, launching default browser via `xdg-open` without requiring the daemon).
- **`systemd --user` unit:** Source at `share/systemd/user/omagdrive-daemon.service.in`, configured via `configure_file` with absolute `ExecStart=${CMAKE_INSTALL_FULL_BINDIR}/omagdrive-daemon`, `Type=notify`, `TimeoutStopSec=30`, `ExecStartPre=-${CMAKE_INSTALL_FULL_BINDIR}/omagdrive-ctl unmount-stale` and `ExecStopPost=-${CMAKE_INSTALL_FULL_BINDIR}/omagdrive-ctl unmount-stale` (which inspects `/proc/self/mountinfo` and calls `fusermount3 -u -z ~/GoogleDrive` only when that exact mountpoint has filesystem type `fuse.omagdrive`, leaving unrelated mounts untouched), and graceful `EBUSY` lazy-unmount fallback on `SIGTERM`. The daemon binds `daemon.sock` and sends `sd_notify("READY=1")` immediately even when unauthenticated or on mount failure, mounting and unmounting dynamically on `start_oauth` / `disconnect`. Installed to `${CMAKE_INSTALL_DATADIR}/systemd/user` (overridable CMake cache variable for system packages).

## Risks / Trade-offs

- [Drive v3 has no conditional `If-Match` upload] -> Mitigation: Check remote `headRevisionId`/`md5Checksum` right before committing upload to narrow the race window, and document the small residual concurrent-edit race clearly.
- [Kernel `NotifyEntry`/`NotifyContent`/`NotifyDelete` do not synthesize parent-directory `inotify` events] -> Mitigation: Verified in Spike 0.1 (`spikes/S01-fuse-notify-inotify.md`). Invalidate kernel page cache and dentries with `NotifyContent`/`NotifyDelete`/`NotifyEntry` from the sync goroutine, and document that open folder views refresh on re-read or `F5` (while file-level watches receive `DELETE_SELF` on deletes).
- [Folio thumbnailers and `$HOME` backup crawlers hydrating uncached Drive files] -> Mitigation: Verified in Spike 0.3 (`spikes/S03-folio-mount-and-thumbnails.md`) that Folio 0.8.4 runs image/video/PDF thumbnailers and 4 KiB text previews directly over FUSE paths, and checks `~/.cache/thumbnails/` (`Thumb::MTime` whole seconds) before opening the file. Bound concurrent Range reads in the daemon, keep `~/.cache/thumbnails/` pre-seeding from Drive's `thumbnailLink` ready if media-folder hydration proves heavy, and document excluding `~/GoogleDrive` from `$HOME` backup tools in `README.md`.
- [Free-disk exhaustion from pinning multi-terabyte folders] -> Mitigation: Pre-pin size estimation against `statfs` minus 2 GiB reserve plus 1 GiB low-water hydration pause and explicit `ENOSPC` handling.
- [`changes.list` polling vs Omarchy's never-poll guideline] -> Mitigation: Poll every 30-60s with idle backoff since Drive push webhooks require a public HTTPS endpoint; keep GUI-to-daemon IPC strictly event-driven via UNIX socket push.
- [CI container lacks `/dev/fuse` and offline Go module cache] -> Mitigation: Verified in Spike 0.5 (`spikes/S05-dev-fuse-ci-policy.md`). Keep `daemon/vendor/` gitignored (never committing 80-120 MiB of transpiled C-to-Go code); populate `daemon/vendor/` locally so sandboxed/offline `bin/build` uses `-mod=vendor` when present, falling back to `-mod=readonly` in CI after `go mod download`. Run `unit` and `gui` CTest tiers without `/dev/fuse`, and run the `fuse` CTest tier on a plain `ubuntu-latest` VM with `OMAGDRIVE_REQUIRE_FUSE=1` so missing `/dev/fuse` fails CI instead of silently skipping.
- [Folio plugin permission check rejecting scripts/folders] -> Mitigation: CMake install enforces `0755`/`0644` (owner-writable only) on plugin directory and files.

## Migration Plan

1. Local installation configures CMake with the `~/.local` prefix before generating configured assets (`manifest.json`, `omagdrive-open.desktop`, `omagdrive-daemon.service`) so embedded binary paths point to `~/.local/bin/`:
   `cmake -B build -DCMAKE_INSTALL_PREFIX="$HOME/.local" && cmake --build build && cmake --install build`
   This installs:
   - `~/.local/bin/omagdrive`, `~/.local/bin/omagdrive-ctl`, `~/.local/bin/omagdrive-daemon`
   - `~/.local/share/applications/omagdrive.desktop`, `~/.local/share/applications/omagdrive-open.desktop`
   - `~/.local/share/icons/hicolor/scalable/apps/omagdrive.svg`
   - `~/.local/share/mime/packages/omagdrive.xml`
   - `~/.local/share/folio/plugins/omagdrive/`
   - `~/.local/share/systemd/user/omagdrive-daemon.service`
2. Refresh MIME and desktop caches (`update-mime-database ~/.local/share/mime`, `update-desktop-database ~/.local/share/applications`) and run `systemctl --user daemon-reload && systemctl --user enable --now omagdrive-daemon.service`.
3. Rollback / uninstall: `systemctl --user disable --now omagdrive-daemon.service`, `omagdrive-ctl unmount-stale` (or `fusermount3 -u -z ~/GoogleDrive` when mounted as `fuse.omagdrive`), and `xargs -d '\n' -r rm -- < build/install_manifest.txt` (newline-delimited so spaces in `$HOME` are preserved). User data under `~/.local/share/omagdrive` and `~/.local/state/omagdrive` stays intact unless explicitly removed.
