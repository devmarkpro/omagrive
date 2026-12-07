# Spike S04: Editor save syscall and FUSE op patterns (`QSaveFile`, `nvim`, `gio save`)

## Question

From `tasks.md` 0.4: What exact file open, write, close/release, rename, and unlink sequences do `QSaveFile` (`setDirectWriteFallback(false)`), Vim/Neovim, and `gio save` (`.goutputstream-*`) issue on this desktop, what is the close-vs-rename ordering for each, and do our rename, closed-temp-file enqueue, rename-away reattach, and editor-junk rules cover all three?

## Environment

- OS / Kernel: Omarchy Linux, kernel `7.3.6-11-omarchy`
- Qt: `6.12.1` (`QSaveFile`, `setDirectWriteFallback(false)`)
- GLib / `gio`: `2.90.2` (`gio save`)
- Editor: `nvim` `0.12.6` (Omarchy's installed default editor. `vim` and `strace` are not installed on this machine, so operations were traced directly at the FUSE layer via `hanwen/go-fuse/v2` `v2.12.1`)

## Method

1. Mounted a logging read/write `hanwen/go-fuse/v2/fs` filesystem at `/tmp/omagdrive-s04*` with a pre-existing `target.txt` (`ino=101`, `"initial content\n"`), recording every `LOOKUP`, `CREATE`, `OPEN`, `READ`, `WRITE`, `SETATTR`, `FSYNC`, `FLUSH`, `RELEASE`, `RENAME` (with flags), and `UNLINK` with sequence numbers and inode IDs.
2. Ran three editors headlessly against `$MNT/target.txt`:
   - `qsavefile-helper "$MNT/target.txt"` (Qt 6 `QSaveFile` with `setDirectWriteFallback(false)`).
   - `printf "saved via gio save\n" | gio save "$MNT/target.txt"`.
   - `nvim -u NONE --headless -c 'set backupskip= backupdir=. directory=.' -c 'call append(line("$"), "saved nvim")' -c 'wq' target.txt` (clearing `backupskip` so `/tmp/*` behaves like `~/GoogleDrive`, plus a second run with `swapfile` enabled to capture `.target.txt.swp`).

## Observed result

### Case 1: `QSaveFile` (`setDirectWriteFallback(false)`, Qt 6.12.1)

```text
[001] LOOKUP parent=1 name="target.txt" -> ino=101
[002] LOOKUP parent=1 name="target.txt.ymDJWt" -> ENOENT
[003] CREATE parent=1 name="target.txt.ymDJWt" flags=O_RDWR|O_CREAT|O_EXCL mode=0600 -> ino=102
[004] SETATTR ino=102 (mode=0644)
[005] WRITE ino=102 off=0 len=20
[006] FSYNC ino=102 flags=0x1
[007] FLUSH ino=102
[008] RELEASE ino=102
[009] LOOKUP parent=1 name="target.txt" -> ino=101
[010] RENAME srcParent=1 "target.txt.ymDJWt" (ino=102) -> dstParent=1 "target.txt" (replacedIno=101) flags=0x0
```

Key observations:
- `QSaveFile` closes (`FLUSH` + `RELEASE`) its temp file **before** `RENAME` (`[007]`/`[008]` before `[010]`).
- The temp filename is `<filename>.<6 random chars>` (`target.txt.ymDJWt`), which is not matched by static suffix/prefix junk patterns like `.goutputstream-*`.

### Case 2: `gio save` (GLib 2.90.2)

```text
[001] LOOKUP parent=1 name="target.txt" -> ino=101
[002] OPEN ino=101 flags=O_WRONLY
[003] LOOKUP parent=1 name=".goutputstream-VK2VZ3" -> ENOENT
[004] CREATE parent=1 name=".goutputstream-VK2VZ3" flags=O_WRONLY|O_CREAT|O_EXCL mode=0644 -> ino=102
[005] SETATTR ino=102 ()
[006] SETATTR ino=102 (mode=0644)
[007] FLUSH ino=101
[008] RELEASE ino=101
[009] WRITE ino=102 off=0 len=19
[010] FSYNC ino=102 flags=0x0
[011] LOOKUP parent=1 name="target.txt" -> ino=101
[012] RENAME srcParent=1 ".goutputstream-VK2VZ3" (ino=102) -> dstParent=1 "target.txt" (replacedIno=101) flags=0x0
[013] FLUSH ino=102
[014] RELEASE ino=102
```

Key observations:
- GLib opens `target.txt` (`ino=101`) with `O_WRONLY` (`[002]`) purely as a writability check, then closes it (`[007]`/`[008]`) with zero writes and no `O_TRUNC`.
- GLib keeps `.goutputstream-VK2VZ3` (`ino=102`) **open across `RENAME`** (`[012]` before `[013]`/`[014]`).
- Note that this close-vs-rename ordering is the opposite of the earlier assumption in `design.md` (`QSaveFile` closed before rename, while `gio save` closed after rename).

### Case 3: `nvim` (Neovim 0.12.6, with `backupskip=` matching `~/GoogleDrive`)

```text
[009] LOOKUP parent=1 name="4913" -> ENOENT
[011] CREATE parent=1 name="4913" flags=O_WRONLY|O_CREAT|O_EXCL mode=0644 -> ino=102
[012] SETATTR ino=102 ()
[013] FLUSH ino=102
[014] RELEASE ino=102
[015] UNLINK parent=1 name="4913" (ino=102)
[020] RENAME srcParent=1 "target.txt" (ino=101) -> dstParent=1 "target.txt~" (replacedIno=0) flags=0x0
[022] CREATE parent=1 name="target.txt" flags=O_WRONLY|O_CREAT|O_TRUNC mode=0644 -> ino=103
[023] WRITE ino=103 off=0 len=27
[024] FSYNC ino=103 flags=0x0
[025] FLUSH ino=103
[026] RELEASE ino=103
[027] SETATTR ino=103 (mode=0644)
[028] UNLINK parent=1 name="target.txt~" (ino=101)
```

With `swapfile` enabled in the same directory, `nvim` also created, wrote, fsynced, released, and unlinked `.target.txt.swp`.

## Decision

1. **Lazy dirty/hydration on write, never on `Open(O_WRONLY)` alone:** Opening an existing file with `O_WRONLY` without `O_TRUNC` (as `gio save` does at `[002]`) must neither mark the node dirty nor trigger a full-file download. Only actual `Write`, `O_TRUNC`, or `Setattr(size)` marks dirty or triggers pre-write hydration.
2. **Keep `src_node_id` alive across non-directory `Rename(src, dst)` (`INV-FUSE-04`):** Confirmed necessary for `gio save` (where `FLUSH` and `RELEASE` arrive on `src_node_id` *after* `Rename`), as well as matching `hanwen/go-fuse/v2/fs` inode movement.
3. **Closed-temp-file rename enqueue applies to all closed local-only (`drive_id == NULL`) or `dirty` `src` nodes (not only ignored names):** Confirmed necessary for `QSaveFile`, which closes `target.txt.ymDJWt` *before* renaming it over `target.txt`. On `Rename(src, dst)` onto a non-ignored target, if `open_handles == 0` and `src` is local-only or already dirty, mark surviving `src_node_id` dirty, increment `generation`, cancel any pending debounced create for `src` (trashing any superseded in-flight create's returned Drive ID on completion), and enqueue content upload immediately. Clean Drive-backed `src` renames stay metadata-only so uncached files are never overwritten with empty or partial blobs. Keep the short post-`Release` upload debounce (1-2s) so `QSaveFile`'s temp file (`target.txt.<6chars>`) is canceled by `Rename` before ever being uploaded as a stray Drive file.
4. **Rename-away reattach + local-only ignored backup unlink:** Confirmed necessary for `nvim` (`target.txt -> target.txt~`, `create target.txt`, `unlink target.txt~`). When `target.txt` is renamed to an ignored `*~` backup name, stash its `drive_id`/revisions/pin metadata in the 10-second reattach table, leave `target.txt~` local-only, reattach on `CREATE target.txt`, and ignore the subsequent `UNLINK target.txt~` so Drive never receives a bogus trash op.
5. **`chmod`/`chown` (`Setattr` mode/empty) no-op:** Confirmed necessary by both `gio save` (`[005]`, `[006]`) and `nvim` (`[012]`, `[027]`).
6. Keep these exact three recorded traces as the seed fixtures for the M3 editor-save conformance test suite (`INV-FUSE-04`).

## Spec and design impact

- Updated `openspec/changes/google-drive-streaming-app/design.md` §4 (Writes & uploads, Atomic editor saves & temp junk) to fix the close-vs-rename attribution (`QSaveFile` closes before rename, while `gio save` closes after rename), generalize closed-temp-file enqueue to any closed local-only or `dirty` `src` renamed over `dst` while keeping clean Drive-backed renames metadata-only, specify in-flight create handling and `generation` increment, restrict reattachment strictly to rename-away saves (not ordinary `unlink`), and add the rule that `Open(O_WRONLY)` without `O_TRUNC` or `Write` never triggers hydration or marks dirty.
- Updated `openspec/changes/google-drive-streaming-app/tasks.md` 4.2 to match the verified close-vs-rename ordering.
- `drive-streaming-mount/spec.md`: None (observable behavior requirement already covers all three patterns).
