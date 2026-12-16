# Named Invariants (`docs/invariants.md`)

Single source of truth for OmaGDrive's non-negotiable engineering invariants.
Reference these IDs in `AGENTS.md`, `.agents/review-guidelines.md`, `.agents/security-review-guidelines.md`, `.coderabbit.yaml`, test names (for example `TestINV_DATA_02_PinnedNeverEvicted`), and code comments (`// INV-STORE-01`).

Enforcement stages follow a promotion ladder: `prose` -> `checklist` -> `guard` (lint, static analysis, or automated test). Each milestone retro reviews which invariants can move up a stage.

## FUSE and kernel safety

| ID | Rule | Source | Stage | Target mechanical guard |
| --- | --- | --- | --- | --- |
| `INV-FUSE-01` | Never call `NotifyContent`, `NotifyEntry`, or `NotifyDelete` from inside a FUSE op callback; route invalidations through a dedicated async goroutine. | `design.md` §4 | checklist | `forbidigo` banning `Notify(Content\|Entry\|Delete)` outside the invalidator package |
| `INV-FUSE-02` | Only call `Notify*` on an `*fs.Inode` that is currently live in `go-fuse`'s in-memory tree; never instantiate forgotten inodes to invalidate them. | `design.md` §4 | checklist | Unit test with forgotten inode + invalidator lookup check |
| `INV-FUSE-03` | FUSE handlers (`fs` package) must not import the Drive HTTP client directly for unguarded synchronous sync operations; interactive reads go through the bounded Range fetcher with 5s connect timeout and sticky offline backoff. | `design.md` §4 | guard | `depguard` restricting `fs` package imports + offline `EIO` timeout test |
| `INV-FUSE-04` | Non-directory `Rename(src, dst)` over an existing `drive_id` keeps `src_node_id` alive and retires `dst_node_id`: when `src` has complete local content on disk (local-only `drive_id == NULL`, `dirty`, or fully hydrated), transfer `dst`'s Drive/pin metadata onto `src_node_id`, mark `dirty`, enqueue content `update`, and queue detached `trash` (immutable `target_drive_id`) for any prior or superseded in-flight `src` Drive ID; when `src` is a clean Drive-backed node that is not fully hydrated locally (uncached or partially cached), keep `src`'s `drive_id` with a metadata-only rename and queue detached `trash` (immutable `target_drive_id`) for `dst`'s `drive_id`. Directory overwrites keep `src`'s `drive_id` and verify `dst` has zero remote children immediately before trashing `dst`. | `design.md` §2, §4 | guard | Unit + live FUSE tests (`TestINV_FUSE_04_*` across `internal/store/rename_trash_test.go` and `internal/fs/rename_trash_test.go`; `TestUploader_DetachedTargetDriveIDTrashRetriesAnd404Idempotent`, `TestUploader_DirOverwriteEmptyTrashesDst`, `TestUploader_DirOverwriteRemotelyPopulatedConflictResync`, `TestUploader_MoveOutOfTrashedOldParentPreservesRemoveParents`, `TestUploader_InFlightLocalDirCreateSupersededByRenameReCreatesAtNewName`, and `TestUploader_BatchReload*` in `internal/syncer/uploader_test.go`; plus `TestFUSE_VimEsSavePreservesDriveIDAndToleratesENOTSUPXattr`, `TestFUSE_GioSaveAndQSaveFilePatternPreserveDriveID`, and `TestFUSE_DirectoryOverwriteEmptyAndRemotelyPopulatedConflict` in `cmd/omagdrive-daemon/fuse_test.go`) |

## Data safety and pinning

| ID | Rule | Source | Stage | Target mechanical guard |
| --- | --- | --- | --- | --- |
| `INV-DATA-01` | Never call Google Drive `files.delete` anywhere in the codebase. Local unlinks and `.Trash-$UID` moves only queue `trashed=true`; deleting inside `.Trash-$UID/files/` only forgets locally. | `proposal.md`, `design.md` §4 | guard | `forbidigo` in `daemon/.golangci.yml` + `repo-hygiene` CI grep banning `Files.Delete` / `EmptyTrash` / `NewFilesService` |
| `INV-DATA-02` | Never evict effectively pinned files (`direct_pin` or pinned ancestor) or dirty unsynced files. Open unpinned files keep open handles intact when sliding-window hole-punching (`FALLOC_FL_PUNCH_HOLE`) reclaims clean chunks. | `design.md` §2 | guard | Unit & live FUSE tests for pinned/dirty immunity, multi-open-file LRU hole-punching, and safe unpin (`TestINV_DATA_02_*`, `TestPinManager_*`, `TestFUSE_PinnedHydrationAndStreamingEviction`, `TestFUSE_PinUnpinAndOfflineReboot`) |
| `INV-DATA-03` | Applying a remote change to a `dirty` node never overwrites its local blob or `base_revision_id`/`base_md5`; it only marks `remote_changed = 1`. Dirty uploads check remote head revision/MD5 before commit and fork `<stem> (conflict YYYY-MM-DD HHMM)<ext>` on mismatch. | `design.md` §3 | checklist | Mock-Drive conflict tests covering concurrent remote + local edits |
| `INV-DATA-04` | Free-disk guards enforce the 2 GiB reserve before pinning and pause background hydration at the 1 GiB low-water mark (`ENOSPC` handled cleanly without corrupting SQLite). | `design.md` §3 | guard | Unit tests injecting low-disk `statfs` reserves/low-water marks and `ENOSPC` write failures (`TestINV_DATA_04_*`, `TestPinManager_PinLowDiskReserveRefused`) |

## Storage and SQLite consistency

| ID | Rule | Source | Stage | Target mechanical guard |
| --- | --- | --- | --- | --- |
| `INV-STORE-01` | Crash write order is always: write blob bytes -> `fsync` blob -> commit SQLite transaction. Startup reconciles orphan blobs and stale chunk rows. | `design.md` §2 | checklist | `crashtest` build-tag fault-injection tests killing between steps |
| `INV-STORE-02` | Open SQLite exclusively through the store constructor that sets DSN PRAGMAs (`busy_timeout(5000)`, `journal_mode(WAL)`, `synchronous(NORMAL)`, `foreign_keys(1)`, plus `query_only(1)` on the reader pool) so every pooled connection inherits them. | `design.md` §2 | guard | `forbidigo` banning raw `sql\.Open\(` outside `store/db.go` + pooled concurrency test |
| `INV-STORE-03` | Cache accounting uses allocated sparse disk blocks (`st_blocks * 512`), never logical file size; FUSE `GetAttr` reports `ceil(size/512)` blocks for online-only files and live local size/mtime for dirty or local-only (`dirty=1` or `drive_id IS NULL`) blobs. | `design.md` §2, §4 | guard | `TestFUSE_INV_STORE_03_DirtyAndOpenWriteLiveGetAttr` + sparse-block accounting tests (`internal/store/blobs_test.go`, `internal/fs/fuse_test.go`) |

## Security and system isolation

| ID | Rule | Source | Stage | Target mechanical guard |
| --- | --- | --- | --- | --- |
| `INV-SEC-01` | OAuth client secrets and tokens live only in `~/.local/state/omagdrive/credentials.json` and `token.json` written atomically with `0600` permissions (never in `~/.config/`). | `design.md` §5 | guard | Unit tests asserting exact `0600` file mode and atomic rename writes |
| `INV-SEC-02` | Never log, print, or emit OAuth tokens, refresh tokens, client secrets, or authorization codes in stdout, stderr, IPC payloads, or debug logs. | `design.md` §5 | guard | `slog` `ReplaceAttr` redactor + negative test asserting redaction |
| `INV-SEC-03` | OAuth2 loopback binds strictly to `127.0.0.1:0` with cryptographic random `state`, PKCE `code_verifier`, single in-flight flow, and 5-minute timeout. | `design.md` §5 | guard | Unit tests verifying bind host, invalid `state` rejection, concurrent flow rejection, and timeout |
| `INV-SEC-04` | Daemon UNIX socket lives in `$XDG_RUNTIME_DIR/omagdrive/daemon.sock` inside a `0700` directory. `unmount-stale` checks `/proc/self/mountinfo` and only unmounts `~/GoogleDrive` when its filesystem type is `fuse.omagdrive`. | `design.md` §5 | checklist | Unit tests verifying dir mode `0700` and non-`fuse.omagdrive` mount safety |
| `INV-SEC-05` | Workspace stub `.gdoc`/`.gsheet`/`.gslides`/`.glink` opener (`omagdrive-ctl open-doc`) validates parsed JSON URLs strictly (`https://` only, no shell interpolation) before invoking `xdg-open`, and rejects non-matching schemes or malformed stubs. | `design.md` §5 | checklist | Unit + CLI tests with hostile stub payloads (`file://`, `javascript:`, shell metacharacters) |

## IPC, CLI, and Folio contract

| ID | Rule | Source | Stage | Target mechanical guard |
| --- | --- | --- | --- | --- |
| `INV-IPC-01` | IPC status payloads include `protocol_version`, machine-readable `sync_state`/`error_code` enums (never pre-translated UI strings for Qt), and byte counts. `subscribe` delivers an initial snapshot and recovers from channel overflow via a coalesced dirty-signal snapshot without polling. | `design.md` §5 | checklist | Shared golden JSON fixtures parsed by both Go and Qt tests + overflow drop test |
| `INV-IPC-02` | `omagdrive-ctl folio poll` and `folio details` exit `0` with degraded JSON when the daemon is down, return within Folio's 2-second timeout, emit monotonic `state_gen`, and translate detail values in Go using `FOLIO_LANGUAGE`. | `design.md` §5 | checklist | CLI/Folio schema + timing tests with stopped daemon and `FOLIO_LANGUAGE=da-DK` |
| `INV-IPC-03` | `src/main.cpp` resolves sibling `omagdrive-ctl` from `/proc/self/exe` and `execv`s it only for CLI subcommands, never for `"open"` or Qt runtime flags (`-platform`, `-style`, `-qmljsdebugger`, `-reverse`). | `design.md` §1 | checklist | Offscreen Qt + `tests/test_cli.py` dispatch tests |

## GUI and Omarchy integration

| ID | Rule | Source | Stage | Target mechanical guard |
| --- | --- | --- | --- | --- |
| `INV-GUI-01` | C++ stays strictly to the thin GUI shell (`src/`); never move Drive API, FUSE, SQLite, or OAuth logic into C++, and never edit the shared `Theme`/`Translator` boilerplate from `omarchy-make-app`. | `design.md` §1 | checklist | `pr-reviewer` scope gate + offscreen Qt tests |
| `INV-GUI-02` | `src/*.qml` passes `qmllint --unqualified disable` with zero warnings, `en.json` and `da.json` stay in key parity across Qt and Folio catalogs, and no polling timers exist in QML/C++. | `tasks.md` §6 | checklist | CI `qmllint` + i18n key-parity check + offscreen QML warning-as-failure test |
