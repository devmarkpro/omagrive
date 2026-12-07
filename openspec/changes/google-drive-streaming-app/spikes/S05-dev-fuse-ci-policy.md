# Spike S05: Local `/dev/fuse` availability and CI gating policy

## Question

From `tasks.md` 0.5: Is `/dev/fuse` available and mountable locally by an unprivileged user, and how should CTest and GitHub Actions gate live FUSE3 kernel-mount tests versus pure unit and offscreen GUI tests?

## Environment

- OS / Kernel: Omarchy Linux, kernel `7.3.6-11-omarchy`
- FUSE: `fusermount3` `3.18.3`
- Go: `go1.27.4 linux/amd64`, `github.com/hanwen/go-fuse/v2` `v2.12.1`
- CMake / CTest: `4.5.1`

## Method

1. Inspected `/dev/fuse` device node permissions (`ls -l /dev/fuse`).
2. Mounted and unmounted a live `hanwen/go-fuse/v2/fs` filesystem (`fuse.omagdrive`) under `mktemp -d /tmp/...` as unprivileged user `mark` both on the host and inside a restricted sandbox namespace.
3. Checked how CTest labels (`unit`, `fuse`, `gui`, `drive`) map to GitHub Actions runners (`archlinux:latest` container vs plain `ubuntu-latest` VM).

## Observed result

- Local host device node: `crw-rw-rw- 1 root root 10, 229 /dev/fuse` (world read/write).
- On the host as unprivileged user `mark`, `hanwen/go-fuse/v2/fs.Mount` via `/usr/bin/fusermount3` succeeded, appeared in `/proc/self/mountinfo` as `fuse.omagdrive`, and unmounted cleanly via `server.Unmount()` / `fusermount3 -uz`.
- Inside restricted Linux sandboxes or unprivileged containers lacking `/dev/fuse` or running under `PR_SET_NO_NEW_PRIVS` (which blocks setuid `fusermount3`), `/usr/bin/fusermount3` exits with:
  `/usr/bin/fusermount3: mount failed: Function not implemented` (`exit status 1`).

## Decision

Adopt a four-label CTest tier policy and two-runner CI split:

| CTest label | What runs | Local default (`bin/test`) | CI runner | Missing `/dev/fuse` behavior |
| --- | --- | --- | --- | --- |
| `unit` | Go pure-logic, SQLite, mock-Drive, FUSE handler tests (no kernel mount) | Always runs | `ubuntu-latest` VM + `archlinux:latest` container | Does not use `/dev/fuse` |
| `gui` | Offscreen Qt/QML tests (`QT_QPA_PLATFORM=offscreen`), `qmllint`, CLI tests | Always runs | `archlinux:latest` container (matching Arch Qt 6) | Does not use `/dev/fuse` |
| `fuse` | Live FUSE3 kernel-mount tests under `mktemp -d` (`daemon/internal/fuseprobe/` and M1-M3 mount tests) | Runs on host, skips cleanly if `/dev/fuse` or `fusermount3` is unavailable | Plain `ubuntu-latest` VM with `fuse3` installed and `OMAGDRIVE_REQUIRE_FUSE=1` | Skips cleanly by default, and **fails** when `OMAGDRIVE_REQUIRE_FUSE=1` so CI never goes falsely green |
| `drive` | Real Google Drive API smoke tests (`OMAGDRIVE_TEST_ROOT_FOLDER_ID`) | Manual opt-in only | Never in CI | Not applicable |

Rules enforced on every live FUSE test:
- Always mount in `t.TempDir()` / `mktemp -d` (never `~/GoogleDrive`).
- Always register `t.Cleanup` calling `server.Unmount()` with a `fusermount3 -uz` fallback.
- Never allow `fuse` tests to hang CI: bound Go test timeouts (`-timeout 60s`) and wrap mount operations with context/command timeouts.

## Spec and design impact

- `design.md` §Risks ("CI container lacks `/dev/fuse`"): confirmed and implemented via `unit`/`gui`/`fuse` CTest labels plus `OMAGDRIVE_REQUIRE_FUSE=1` on the plain `ubuntu-latest` CI job.
- `specs/`: None (test infrastructure policy).
