# daemon/AGENTS.md

Go module (`github.com/devmarkpro/omagrive/daemon`) building `omagdrive-daemon` and `omagdrive-ctl`.

## Build and test commands

- Use `-mod=vendor` locally when `daemon/vendor/` exists, and `-mod=readonly` in CI (`daemon/vendor/` is gitignored; never commit it).
- Unit tests (no `/dev/fuse`): `go test -mod=vendor -count=1 ./...` or `ctest --test-dir build -L unit`.
- Live FUSE tests (build tag `fuse`): `go test -mod=vendor -tags=fuse -count=1 -timeout=60s -run TestFUSE ./...` or `ctest --test-dir build -L fuse`.
- Set `OMAGDRIVE_REQUIRE_FUSE=1` when `/dev/fuse` must be present and mount failure must fail the run rather than skip.

## Subsystem invariants

Every rule below maps to `docs/invariants.md` and is enforced by `daemon/.golangci.yml` and tests:

- **FUSE safety (`INV-FUSE-01..04`):** Never call `NotifyContent`/`NotifyEntry`/`NotifyDelete` from a FUSE handler; route all invalidations through the async invalidator and only on live `*fs.Inode`s. Keep `internal/fs` free of direct `internal/drive` or `drive/v3` imports. Preserve `src_node_id` on non-directory `Rename(src, dst)` over a `drive_id`, do not dirty/hydrate on `Open(O_WRONLY)` without `O_TRUNC`/`Write`, and handle `QSaveFile` (closed before rename), `gio save` (open across rename), and `nvim` (`4913`, `.swp`, `*~` rename-away).
- **Data safety (`INV-DATA-01..04`):** Never call Drive `Files.Delete` or `Files.EmptyTrash`. Keep pinned and dirty files immune to eviction. Never overwrite dirty local blobs on remote changes.
- **Storage (`INV-STORE-01..03`):** Always order writes as blob -> `fsync` -> SQLite commit. Open SQLite only through `internal/store/db.go` with DSN PRAGMAs. Measure cache usage via `st_blocks * 512`.
- **Security (`INV-SEC-01..05`):** Keep OAuth secrets/tokens in `0600` atomic files under `~/.local/state/omagdrive/` (never `~/.config/`), redact all secrets from logs/IPC, bind OAuth loopback strictly to `127.0.0.1:0`, put `daemon.sock` in a `0700` runtime dir, validate `https://` URLs strictly in `open-doc`, and verify `fuse.omagdrive` in `/proc/self/mountinfo` inside `unmount-stale`.
- **Testing hygiene:** Always mount live FUSE tests in `t.TempDir()`, never `~/GoogleDrive`, isolate state/config paths via env vars, and register `t.Cleanup` calling `server.Unmount()` with `fusermount3 -uz` fallback.
