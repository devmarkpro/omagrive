# Proposal

## Why

Multi-terabyte Google Drive accounts cannot be synced in full to a local laptop disk, yet daily work in Folio still expects a normal `~/GoogleDrive` folder where files open on demand and selected files or folders stay available offline. On Omarchy Linux, existing tools like `rclone mount` lack eviction-proof per-file pinning, lose their directory tree after an offline reboot, and break Folio's trash and Google Docs handling.

## What Changes

- Introduce `omagdrive`, a thin Omarchy desktop app (C++ and Qt Quick) installed to the app launcher as **OmaGDrive**, delegating all headless CLI operations to a companion Go CLI binary (`omagdrive-ctl`) so C++ stays strictly to the GUI shell.
- Introduce `omagdrive-daemon`, a background Go daemon managed by `systemd --user` that mounts `~/GoogleDrive` on login via `hanwen/go-fuse/v2`, persists metadata in an account-namespaced SQLite WAL index, and syncs two-way against Google Drive API v3.
- Add database-backed local storage separating eviction-immune pinned files from bounded LRU streaming cache entries so users can mark files or folders as **Keep Downloaded** and revert them with **Remove Local Copy**, guarded against filling the local disk.
- Add virtual `.gdoc`, `.gsheet`, `.gslides`, and `.glink` stubs with a dedicated MIME handler so opening Google Workspace documents and Drive shortcuts from Folio launches the default web browser instead of LibreOffice Writer.
- Add virtual `.Trash-$UID` handling and safe `unlink` mapping inside the FUSE mount so deleting uncached files in Folio or the shell moves them to Google Drive Trash without downloading their bytes first and never issues permanent remote deletes.
- Add a Folio plugin (`~/.local/share/folio/plugins/omagdrive/`) calling `omagdrive-ctl` directly to show Google Drive in the sidebar, expose **Keep Downloaded**, **Remove Local Copy**, and **Copy Drive Link** in the right-click menu, and show translated per-file sync state in Columns view.
- Add a guided OAuth2 Desktop loopback sign-in flow using the user's own free Google Cloud OAuth Client ID and Secret (configured in **In production** mode so personal Gmail refresh tokens do not expire every 7 days).

## Capabilities

### New Capabilities
- `drive-streaming-mount`: FUSE3 mount at `~/GoogleDrive` with persistent SQLite WAL metadata index, initial metadata crawl, on-demand sparse streaming cache, two-way file sync with atomic-save preservation and conflict forking, zero-download Drive Trash mapping, `.gdoc`/`.gsheet`/`.gslides`/`.glink` stubs, and `systemd --user` auto-mount on login.
- `offline-pinning`: Per-file and per-folder "Keep Downloaded" and "Remove Local Copy" behavior with eviction immunity, free-disk space guards, automatic sync of new remote files in pinned folders, and offline availability across reboots.
- `google-drive-auth`: Guided Google Cloud OAuth2 loopback authorization, secure `0600` credential and token storage outside dotfiles config, automatic token refresh, and per-account state isolation on sign-out and account switching.
- `desktop-app-and-cli`: Thin C++/Qt Quick **OmaGDrive** desktop application following Omarchy conventions (live theme, Hyprland rounding, translations, keyboard shortcuts, setup, status, transfer counts, pins, cache settings) paired with a Go headless CLI (`omagdrive-ctl`, also reachable via `omagdrive <cmd>`) over a local UNIX socket.
- `folio-integration`: Folio file manager plugin providing a guaranteed `~/GoogleDrive` sidebar entry with live sync status, right-click pin/unpin and link-copy actions, translated Columns-view file status rows, and custom MIME registration for Google Workspace web stubs.

### Modified Capabilities
<!-- None; this is a greenfield application with no existing capabilities. -->

## Impact

- New repository layout combining the `omarchy-make-app` C++/Qt Quick/CMake app (`src/`, `tests/`, `share/`, `bin/`) with a single Go module (`daemon/`) building `omagdrive-daemon` and `omagdrive-ctl`, plus Folio plugin assets (`folio-plugin/`).
- Runtime dependencies: Qt 6 (`qt6-base`, `qt6-declarative`, `qt6-svg`, `qt6-wayland`), `fuse3`, `xdg-utils` (all standard on Omarchy; SQLite is embedded via pure-Go `modernc.org/sqlite`).
- Build-time dependencies: `cmake`, `base-devel`, `go` (Go compiles standalone binaries; no Go runtime or `rclone` binary is required at runtime).
- Local user installation configures CMake with `-DCMAKE_INSTALL_PREFIX="$HOME/.local"` before building and installing (`cmake -B build -DCMAKE_INSTALL_PREFIX="$HOME/.local" && cmake --build build && cmake --install build`), placing binaries, `.desktop` files, MIME types, `systemd --user` service, and the Folio plugin under `~/.local/`.
- Git workflow: `main` on `devmarkpro/omagrive` is ruleset-protected, so all work lands via feature branch and pull request.
