# Spike S03: Folio sidebar presentation and thumbnailing over FUSE

## Question

From `tasks.md` 0.3: Does Folio automatically display a FUSE user mount at `~/GoogleDrive` in its sidebar (meaning the plugin should decorate it via `places`) or require a custom plugin `section`, and does Folio run thumbnailers over FUSE mount paths?

## Environment

- OS / Kernel: Omarchy Linux, kernel `7.3.6-11-omarchy`
- Folio: `0.8.4-1` (`/usr/bin/folio`, upstream `omacom/folio` tag `v0.8.4`)
- FUSE: `fusermount3` `3.18.3`, `github.com/hanwen/go-fuse/v2` `v2.12.1`

## Method

1. Inspected `omacom/folio` `v0.8.4` source (`src/places.cpp`, `src/plugins.cpp`, `src/thumbnails.cpp`, `src/foldermodel.cpp`, `docs/plugins.md`) and installed `/usr/share/folio/plugins/dropbox/`.
2. Mounted a logging `fuse.omagdrive` filesystem at a synthetic `$TMPHOME/GoogleDrive` (isolated from `$HOME/GoogleDrive`) containing `photo.png` (1x1 PNG) and `notes.txt` (`"hello from fuse mount\n"`).
3. Launched `/usr/bin/folio "$TMPHOME/GoogleDrive"` offscreen (`QT_QPA_PLATFORM=offscreen`) with `HOME`, `XDG_CACHE_HOME`, `XDG_CONFIG_HOME`, and `XDG_DATA_HOME` pointed at `$TMPHOME`, and inspected both the FUSE operation trace and `$TMPHOME/.cache/thumbnails/`.

## Observed result

### Sidebar behavior (`src/places.cpp`, `src/plugins.cpp`)

- `Places::refreshPlaces()` (`places.cpp:213-250`) enumerates `QDir(m_home).entryList(QDir::Dirs | QDir::NoDotAndDotDot)` and lists every non-hidden top-level directory in `$HOME` under the sidebar's **Home** section (just like `~/Dropbox`).
- `Places::isPhysicalMount()` (`places.cpp:166-172`) requires `device.startsWith("/dev/") && !device.startsWith("/dev/loop") && !device.startsWith("/dev/zram")`, so a `fuse.omagdrive` mount does not appear as a duplicate row under **Devices**.
- `Plugins` (`plugins.cpp:717-723`) applies a plugin poll's `places` array to existing sidebar rows matched by `QDir::cleanPath(expand(mark.path))`, setting custom `icon`, `status`, and `tone` (`quiet`, `warning`, `error`).
- `Plugins::prepare()` (`plugins.cpp:98-114`) accepts absolute command paths (such as `${CMAKE_INSTALL_FULL_BINDIR}/omagdrive-ctl`) as long as the executable and every ancestor directory up to `/` are owned by the user or root and not group- or world-writable (`0755`/`0700` directories, `0755` binary).
- `Plugins` (`plugins.cpp:394`) compares raw `poll` stdout bytes between runs to invalidate cached `details`, confirming our monotonic `state_gen` field triggers Columns-view detail refreshes.

### Thumbnailing over FUSE (`src/thumbnails.cpp`, `src/foldermodel.cpp`, live run)

- Folio does not check filesystem type or skip FUSE mounts in `Thumbnails::loadNow()`, `Thumbnails::generate()`, or `Thumbnails::textPage()`.
- In the live offscreen run on `$TMPHOME/GoogleDrive`, Folio opened and read both files over FUSE:
  ```text
  [007] OPEN ino=101 flags=O_RDONLY          # photo.png
  [008] READ ino=101 off=0 len=4096 (totalReads=1)
  [011] OPEN ino=102 flags=O_RDONLY          # notes.txt (Thumbnails::textPage)
  [012] READ ino=102 off=0 len=4096 (totalReads=2)
  [015] OPEN ino=101 flags=O_RDONLY          # photo.png
  [016] READ ino=101 off=0 len=4096 (totalReads=3)
  ```
- Folio created `$TMPHOME/.cache/thumbnails/normal/d9d6b6d4114dc0f5cd71a48664cc6553.png`.
- `FolderModel::entryFor()` types files with extensions via `QMimeDatabase::MatchExtension` without reading content. `FolderModel::typeByContent()` only opens files with `application/octet-stream` (extensionless files) during thumbnail generation.
- `Thumbnails::probeCache()` (`thumbnails.cpp:403-432`) checks `~/.cache/thumbnails/{normal,large,x-large,xx-large}/MD5(file:///abs/path).png` before opening the source file. `Thumbnails::madeFor()` (`thumbnails.cpp:677-681`) accepts any PNG whose plain `tEXt` `Thumb::MTime` matches whole seconds when `X-Folio::MTime` is absent.

## Decision

- Use **`places` decoration** in the OmaGDrive Folio plugin (never a separate `section`, which would duplicate `~/GoogleDrive` in the sidebar):
  - `manifest.json` omits `section` and `view`, and configures `poll`, `actions` (`pin` and `unpin` in `main`, `link` in `share`, all `under: ["~/GoogleDrive/"]`), and `details` (`under: ["~/GoogleDrive/"]`) with the configured absolute path to `omagdrive-ctl`.
  - When `~/GoogleDrive` exists, `omagdrive-ctl folio poll` always emits `{"places": [{"path": "~/GoogleDrive", "icon": "omagdrive.svg", ...}], "actions": [...], "state_gen": N}`. When the daemon is stopped, it emits `"status": "stopped"`, `"tone": "quiet"`, `"actions": []`. When up to date, it omits `status`. When `~/GoogleDrive` does not exist, it emits `{}`.
- Account for Folio's active thumbnailing over FUSE:
  - Bound concurrent Range reads in the daemon so scrolling a folder full of uncached images, PDFs, or videos cannot saturate bandwidth or stall interactive opens.
  - Pre-seeding `~/.cache/thumbnails/{normal,large}/` from Drive's `thumbnailLink` with plain `tEXt` `Thumb::URI` and `Thumb::MTime` (whole seconds) is confirmed compatible with Folio's `probeCache()`/`madeFor()` check and remains the targeted optimization if thumbnail hydration proves heavy on large media folders.

## Spec and design impact

- Updated `openspec/changes/google-drive-streaming-app/design.md` §5 (Folio plugin) and Risks to lock in the `places`-only manifest structure and record the verified Folio thumbnailing behavior.
- Updated `openspec/changes/google-drive-streaming-app/specs/folio-integration/spec.md` and `openspec/changes/google-drive-streaming-app/specs/desktop-app-and-cli/spec.md` to resolve the Spike 0.3 placeholder in favor of `places` decoration (removing the `section` fallback ambiguity).
- Updated `openspec/changes/google-drive-streaming-app/tasks.md` 5.2 and 5.3 references where needed.
