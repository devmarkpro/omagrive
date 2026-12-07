# daemon/AGENTS.md

Go module (`github.com/devmarkpro/omagrive/daemon`) building `omagdrive-daemon` and `omagdrive-ctl`.

## Build and test commands

- Use `-mod=vendor` when `daemon/vendor/` exists (run `go mod vendor` inside `daemon/` if you want a vendored tree; `daemon/vendor/` is gitignored and must never be committed). On fresh checkouts without `daemon/vendor/` and in CI, use `-mod=readonly`.
- Working directories: run `go` and `golangci-lint` commands from `daemon/`, and run `bin/build`, `bin/test`, and `ctest` commands from the repo root.
- Unit tests (no `/dev/fuse`): from `daemon/`, run `go test -mod=readonly -race -count=1 ./...` (or `-mod=vendor` if vendored); from the repo root, run `ctest --test-dir build -L unit`.
- Live FUSE tests (build tag `fuse`): from `daemon/`, run `go test -mod=readonly -tags=fuse -count=1 -timeout=60s -run TestFUSE ./...` (or `-mod=vendor` if vendored); from the repo root, run `ctest --test-dir build -L fuse`. Name every `//go:build fuse` test `TestFUSE...` (for example `TestFUSE_INV_...`) because both CTest and CI filter with `-run TestFUSE`.
- Set `OMAGDRIVE_REQUIRE_FUSE=1` when `/dev/fuse` must be present and mount failure must fail the run rather than skip.

## Subsystem invariants

Every rule below maps to `docs/invariants.md`, which tracks each invariant's current enforcement stage (`prose`, `checklist`, or automated `guard`) and target mechanical guards (`daemon/.golangci.yml`, CI checks, and runtime tests):

- **FUSE safety (`INV-FUSE-01..04`):** Never call `NotifyContent`/`NotifyEntry`/`NotifyDelete` from a FUSE handler; route all invalidations through the async invalidator and only on live `*fs.Inode`s. Keep `internal/fs` free of direct `internal/drive` or `drive/v3` imports. On non-directory `Rename(src, dst)` over an existing `drive_id`, preserve `src_node_id` and retire `dst_node_id`: when `src` has complete local content on disk (local-only, `dirty`, or fully hydrated), transfer `dst`'s Drive/pin metadata onto `src_node_id`, mark `dirty`, enqueue a content `update`, and queue detached `trash` (immutable `target_drive_id`) for any prior or superseded in-flight `src` Drive ID; when `src` is clean and uncached/partially cached, keep `src`'s `drive_id` with a metadata-only rename and queue detached `trash` (immutable `target_drive_id`) for `dst`. Do not dirty/hydrate on `Open(O_WRONLY)` without `O_TRUNC`, `Write`, or `Setattr(size)`, and handle `QSaveFile` (closed before rename), `gio save` (open across rename), and `vim`/`nvim` (`4913`, `.swp`, `*~` rename-away).
- **Data safety (`INV-DATA-01..04`):** Never call Drive `Files.Delete` or `Files.EmptyTrash`. Keep pinned and dirty files immune to eviction. Never overwrite dirty local blobs on remote changes.
- **Storage (`INV-STORE-01..03`):** Always order writes as blob -> `fsync` -> SQLite commit. Open SQLite only through `internal/store/db.go` with DSN PRAGMAs. Measure cache usage via `st_blocks * 512`.
- **Security (`INV-SEC-01..05`):** Keep OAuth secrets/tokens in `0600` atomic files under `~/.local/state/omagdrive/` (never `~/.config/`), redact all secrets from logs/IPC, bind OAuth loopback strictly to `127.0.0.1:0`, put `daemon.sock` in a `0700` runtime dir, validate `https://` URLs strictly in `open-doc`, and verify `fuse.omagdrive` in `/proc/self/mountinfo` inside `unmount-stale`.
- **Testing hygiene:** Always mount live FUSE tests in `t.TempDir()`, never `~/GoogleDrive`, isolate state/config paths via env vars, and register `t.Cleanup` calling `server.Unmount()` with `fusermount3 -uz` fallback.
