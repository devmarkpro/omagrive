# Spike S02: GLib `gio trash` against virtual `.Trash-$UID`

## Question

From `tasks.md` 0.2: Does GLib `gio trash` against a FUSE mount exposing `.Trash-$UID` (`0700`, owned by current uid/gid) with `files/` and `info/` avoid cross-device copies into `~/.local/share/Trash/`, and what exact filesystem operation sequence does it issue?

## Environment

- OS / Kernel: Omarchy Linux, kernel `7.3.6-11-omarchy`
- GLib / `gio`: `2.90.2`
- FUSE: `fusermount3` `3.18.3`, `github.com/hanwen/go-fuse/v2` `v2.12.1`

## Method

1. Mounted a logging in-memory `hanwen/go-fuse/v2/fs` filesystem at `/tmp/omagdrive-s02.*` exposing:
   - `.Trash-1000` (`0700`, owned by `uid=1000, gid=1000`), with `.Trash-1000/files` (`0700`) and `.Trash-1000/info` (`0700`).
   - `big-uncached.bin` (100 MiB virtual uncached file whose `Read` callback increments `totalReads`).
   - `folder-to-trash/nested.bin` (directory containing a 50 MiB virtual uncached file).
2. Ran `timeout 15s gio trash "$MNT/big-uncached.bin"` and `timeout 15s gio trash "$MNT/folder-to-trash"`.
3. Inspected `.Trash-1000/files/`, `.Trash-1000/info/*.trashinfo`, `~/.local/share/Trash/files/`, and the recorded FUSE operation log.

## Observed result

- Both `gio trash "$MNT/big-uncached.bin"` and `gio trash "$MNT/folder-to-trash"` exited `0`.
- Zero `READ` operations occurred on `big-uncached.bin` (ino=104) or `nested.bin` (ino=106). `~/.local/share/Trash/files/big-uncached.bin` was not created (zero cross-device copy).
- Exact FUSE op sequence recorded for `gio trash "$MNT/big-uncached.bin"`:
  ```text
  [001] LOOKUP parent=1 name="big-uncached.bin" -> ino=104
  [002] LOOKUP parent=1 name=".Trash" -> ENOENT
  [003] LOOKUP parent=1 name=".Trash-1000" -> ino=101
  [004] LOOKUP parent=101 name="info" -> ino=103
  [005] LOOKUP parent=101 name="files" -> ino=102
  [006] LOOKUP parent=103 name="big-uncached.bin.trashinfo" -> ENOENT
  [007] CREATE parent=103 name="big-uncached.bin.trashinfo" flags=O_RDONLY|O_CREAT|O_EXCL mode=0644 -> ino=107
  [008] FLUSH ino=107
  [009] RELEASE ino=107
  [010] LOOKUP parent=103 name="big-uncached.bin.trashinfo.ESA9Z3" -> ENOENT
  [011] CREATE parent=103 name="big-uncached.bin.trashinfo.ESA9Z3" flags=O_RDWR|O_CREAT|O_EXCL mode=0600 -> ino=108
  [012] SETATTR ino=108 (mode=0644)
  [013] FLUSH ino=108
  [014] LOOKUP parent=103 name="big-uncached.bin.trashinfo" -> ino=107
  [015] RELEASE ino=108
  [016] RENAME srcParent=103 "big-uncached.bin.trashinfo.ESA9Z3" (ino=108) -> dstParent=103 "big-uncached.bin.trashinfo" (replacedIno=107) flags=0x0
  [017] LOOKUP parent=103 name="big-uncached.bin.trashinfo.A9A9Z3" -> ENOENT
  [018] CREATE parent=103 name="big-uncached.bin.trashinfo.A9A9Z3" flags=O_RDWR|O_CREAT|O_EXCL mode=0600 -> ino=109
  [019] SETATTR ino=109 (mode=0644)
  [020] WRITE ino=109 off=0 len=68
  [021] FLUSH ino=109
  [022] RELEASE ino=109
  [023] LOOKUP parent=103 name="big-uncached.bin.trashinfo" -> ino=108
  [024] RENAME srcParent=103 "big-uncached.bin.trashinfo.A9A9Z3" (ino=109) -> dstParent=103 "big-uncached.bin.trashinfo" (replacedIno=108) flags=0x0
  [025] LOOKUP parent=102 name="big-uncached.bin" -> ENOENT
  [026] RENAME srcParent=1 "big-uncached.bin" (ino=104) -> dstParent=102 "big-uncached.bin" (replacedIno=0) flags=0x0
  ```
- Resulting `.Trash-1000/info/big-uncached.bin.trashinfo`:
  ```ini
  [Trash Info]
  Path=big-uncached.bin
  DeletionDate=2026-12-07T05:44:10
  ```
- Trashing `folder-to-trash` followed the same `.trashinfo` sequence, then ran `READDIR` + `LOOKUP` inside `folder-to-trash` (zero `READ` on `nested.bin`), and finally `RENAME`d `folder-to-trash` into `.Trash-1000/files/folder-to-trash`.

## Decision

- Expose `.Trash-$UID` (`0700`, owned by the current uid/gid) with `files/` (`0700`) and `info/` (`0700`) at the mount root, keeping `.Trash` absent (`ENOENT`).
- In M3, back `.Trash-$UID/info/` with a real local in-memory/local-only directory that supports `O_CREAT|O_EXCL` collision checks (returning `EEXIST` so GLib allocates `.2.trashinfo` suffixes), arbitrary GLib temporary filenames (`*.trashinfo.<6CHARS>`), `Setattr` (`chmod`), atomic `Rename` overwrite inside `info/`, `Read`, and `Unlink` (used by GLib to clean up if the subsequent `Rename` into `files/` returns `EACCES` for `can_trash = false`).
- Keep `.Trash-$UID/info/` entries strictly local and never upload them to Google Drive.

## Spec and design impact

- Updated `openspec/changes/google-drive-streaming-app/design.md` §4 (Virtual `.Trash-$UID` & `unlink`) to specify the observed GLib 2.90.2 `O_CREAT|O_EXCL` + temp-file + `Setattr` + `Rename` + `Unlink` requirements for `.Trash-$UID/info/`.
- `drive-streaming-mount/spec.md`: None (zero-download trash assumption confirmed).
