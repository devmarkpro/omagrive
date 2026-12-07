# src/AGENTS.md

Thin C++/Qt Quick/QML desktop shell (`omagdrive`) built following the global `omarchy-make-app` skill.

## Rules

- **Thin GUI boundary (`INV-GUI-01`):** Keep all Drive API, FUSE3, SQLite, sync, and OAuth logic in `daemon/` (Go). C++ owns only the `QObject` state/action bridge (`Backend`), UNIX socket client (`IpcClient`), and CLI `execv` handoff to sibling `omagdrive-ctl` (`INV-IPC-03`).
- **Shared Omarchy boilerplate (`INV-GUI-01`):** Keep `src/theme.{h,cpp}` and `src/translator.{h,cpp}` untouched from the `omarchy-make-app` template.
- **Zero polling & live i18n/theme (`INV-GUI-02`):** Never add polling timers in C++ or QML; follow daemon state via `QLocalSocket` push events and translate `syncStateCode`/`errorCode` enums live in QML with `qsTr()` so language switches take effect immediately.
- **QML hygiene (`INV-GUI-02`):** Keep `src/*.qml` clean under `scripts/check-qmllint.sh` (`/usr/lib/qt6/bin/qmllint --unqualified disable src/*.qml`), keep `src/i18n/en.json` and `src/i18n/da.json` in key parity, set `Material.roundedScale: theme.radius` on Material controls, and support RTL mirroring under `LayoutMirroring`.
- **Testing:** Run `bin/test -V -L gui` (which runs `bin/build` first) or `bin/test -V` after every change. When running standalone `ctest --test-dir build -L gui` directly, run `bin/build` first so embedded `qrc:/Main.qml` is current. Every `Main.qml` test must fail on any QML warning. For M5 visual changes, inspect with `omarchy agent look app -- ./build/omagdrive` across default, `catppuccin-latte`, Danish (`da`), and Arabic (`ar`).
