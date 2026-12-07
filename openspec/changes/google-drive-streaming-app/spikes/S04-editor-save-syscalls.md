# Spike S04: Editor save syscall and FUSE op patterns (`QSaveFile`, `nvim`, `gio save`)

## Question

From `tasks.md` 0.4: What exact file open, write, close/release, rename, and unlink sequences do `QSaveFile` (`setDirectWriteFallback(false)`), Vim/Neovim, and `gio save` (`.goutputstream-*`) issue on this desktop, what is the close-vs-rename ordering for each, and do our rename, closed-temp-file enqueue, rename-away reattach, and editor-junk rules cover all three?

## Environment

- OS / Kernel: Omarchy Linux, kernel `7.3.6-11-omarchy` (for `QSaveFile`, `gio save`, and `nvim`), plus Ubuntu 24.04 Linux (`vim` 9.1 + `strace`) for the supplementary `vim -es` `strace` verification
- Qt: `6.12.1` (`QSaveFile`, `setDirectWriteFallback(false)`)
- GLib / `gio`: `2.90.2` (`gio save`)
- Editors: `nvim` `0.12.6` (Omarchy's installed default editor, traced at the FUSE layer via `hanwen/go-fuse/v2` `v2.12.1`) and `VIM - Vi IMproved 9.1` (patches 1-16, 647, 678, 697, traced via `strace -f -e trace=file,close,ftruncate`)

## Method

1. Mounted a logging read/write `hanwen/go-fuse/v2/fs` filesystem at `/tmp/omagdrive-s04*` with a pre-existing `target.txt` (`ino=101`, `"initial content\n"`), recording every `LOOKUP`, `CREATE`, `OPEN`, `READ`, `WRITE`, `SETATTR`, `FSYNC`, `FLUSH`, `RELEASE`, `RENAME` (with flags), and `UNLINK` with sequence numbers and inode IDs.
2. Ran three editors headlessly against `$MNT/target.txt`:
   - `qsavefile-helper "$MNT/target.txt"` (Qt 6 `QSaveFile` with `setDirectWriteFallback(false)`).
   - `printf "saved via gio save\n" | gio save "$MNT/target.txt"`.
   - `nvim -u NONE --headless -c 'set backupskip= backupdir=. directory=.' -c 'call append(line("$"), "saved nvim")' -c 'wq' target.txt` (clearing `backupskip` so `/tmp/*` behaves like `~/GoogleDrive`, plus a second run with `swapfile` enabled to capture `.target.txt.swp`).
3. Verified real `vim -es` + `strace` behavior inside a temporary `mktemp -d` directory on pre-existing `target.txt`:
   - `strace -f -e trace=file,close,ftruncate vim -u NONE -es -c 'set backupskip= backupdir=. directory=.' -c 'call append(line("$"), "saved vim")' -c 'wq' target.txt` (default Vi-compatible `-u NONE`, where `backupcopy=yes` and `swapfile` is enabled).
   - `strace -f -e trace=file,close,ftruncate vim -u NONE -N -es -i NONE -c 'set backupskip= backupdir=. directory=.' -c 'call append(line("$"), "saved vim")' -c 'wq' target.txt` (`nocompatible` `-N`, where `backupcopy=auto`, matching standard Vim user configuration).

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

### Case 4: `vim` (`VIM 9.1` via `strace -f -e trace=file,close,ftruncate`)

In `nocompatible` mode (`vim -u NONE -N -es -i NONE -c 'set backupskip= backupdir=. directory=.' -c 'call append(line("$"), "saved vim")' -c 'wq' target.txt`, where `backupcopy=auto`):

```text
openat(AT_FDCWD, ".target.txt.swp", O_RDWR|O_CREAT|O_EXCL, 0600) = 4
openat(AT_FDCWD, ".target.txt.swx", O_RDWR|O_CREAT|O_EXCL, 0600) = 5
close(5)                                = 0
unlink(".target.txt.swx")               = 0
close(4)                                = 0
unlink(".target.txt.swp")               = 0
openat(AT_FDCWD, ".target.txt.swp", O_RDWR|O_CREAT|O_EXCL|O_NOFOLLOW, 0600) = 4
chmod(".target.txt.swp", 0644)          = 0
close(3)                                = 0
openat(AT_FDCWD, "4913", O_WRONLY|O_CREAT|O_EXCL|O_NOFOLLOW, 0100644) = 3
newfstatat(AT_FDCWD, "4913", {st_mode=S_IFREG|0644, st_size=0, ...}, 0) = 0
close(3)                                = 0
unlink("4913")                          = 0
rename("target.txt", "target.txt~")     = 0
openat(AT_FDCWD, "target.txt", O_WRONLY|O_CREAT, 0644) = 3
ftruncate(3, 0)                         = 0
close(3)                                = 0
setxattr("target.txt", "system.posix_acl_access", ..., 28, 0) = 0
unlink("target.txt~")                   = 0
close(4)                                = 0
unlink("/tmp/.../.target.txt.swp")      = 0
```

And in Vi-compatible `-u NONE -es` (`backupcopy=yes`), `vim` probed `.target.txt.swp`/`.swx` identically, copied `target.txt` into `target.txt~` (`openat(AT_FDCWD, "target.txt~", O_WRONLY|O_CREAT|O_EXCL|O_NOFOLLOW, 0644)`), then opened `target.txt` with `O_WRONLY|O_CREAT` + `ftruncate(3, 0)`, closed it, unlinked `target.txt~`, closed `.target.txt.swp`, and unlinked `.target.txt.swp`.

Key observations:
- `vim` 9.1 issues the exact `.swp`/`.swx`, `4913` probe, `rename("target.txt", "target.txt~")`, and `unlink("target.txt~")` sequence under `backupcopy=auto`, while `openat("target.txt", O_WRONLY|O_CREAT, 0644)` is immediately followed by `ftruncate(3, 0)` (which maps to FUSE `Create`/`Open` + `Setattr(size=0)`, equivalent to `nvim`'s `O_WRONLY|O_CREAT|O_TRUNC` without triggering pre-write download).
- `vim` also issues `getxattr`/`setxattr` (`system.posix_acl_access`), which succeeded (`= 0`) on `/tmp`; Vim's tolerance of FUSE `ENOTSUP` on xattrs was not observed in this `/tmp` trace and remains unverified until M3 live `fuse`-tier verification (`tasks.md` `4.2`).

## Decision

1. **Lazy dirty/hydration on write/truncate, never on `Open(O_WRONLY)` alone:** Opening an existing file with `O_WRONLY` without `O_TRUNC` (as `gio save` does at `[002]`) must neither mark the node dirty nor trigger a full-file download. Only actual `Write`, `O_TRUNC`, or `Setattr(size)` (including `vim`'s `ftruncate(3, 0)`) marks dirty or truncates locally without downloading old bytes.
2. **Keep `src_node_id` alive across non-directory `Rename(src, dst)` (`INV-FUSE-04`):** Confirmed necessary for `gio save` (where `FLUSH` and `RELEASE` arrive on `src_node_id` *after* `Rename`), as well as matching `hanwen/go-fuse/v2/fs` inode movement.
3. **Closed-temp-file rename enqueue & complete-local-content overwrite branch:** Confirmed necessary for `QSaveFile`, which closes `target.txt.ymDJWt` *before* renaming it over `target.txt`. On non-directory `Rename(src, dst)` over an existing `drive_id`, whenever `src` has **complete local content on disk** (`drive_id == NULL`, `dirty`, or fully hydrated — which also covers a `QSaveFile` temp whose debounced `create` completed before `Rename`), keep `src_node_id` alive, increment `generation`, transfer `dst`'s `drive_id`/revisions/pin metadata onto `src_node_id`, mark `dirty = 1`, enqueue content `update` to `dst`'s `drive_id`, cancel any pending debounced `create` for `src`, and queue a detached `trash` with immutable `target_drive_id` for any prior or superseded in-flight `src` Drive ID. Clean Drive-backed `src` nodes that are **not** fully hydrated locally stay metadata-only (keeping `src`'s `drive_id` and queuing detached `trash` with immutable `target_drive_id = dst_drive_id`) so incomplete blobs never overwrite `dst`. Keep the short post-`Release` upload debounce (1-2s) so `QSaveFile`'s temp file (`target.txt.<6chars>`) is canceled by `Rename` before ever being uploaded as a stray Drive file.
4. **Rename-away reattach + local-only ignored backup unlink:** Confirmed necessary for `vim`/`nvim` (`target.txt -> target.txt~`, `create target.txt`, `unlink target.txt~`). When `target.txt` is renamed to an ignored `*~` backup name, stash its `drive_id`/revisions/pin metadata in the 10-second reattach table, leave `target.txt~` local-only, reattach on `CREATE target.txt`, and ignore the subsequent `UNLINK target.txt~` so Drive never receives a bogus trash op.
5. **`chmod`/`chown` (`Setattr` mode/empty) no-op (and xattr `ENOTSUP` follow-up):** `chmod`/`chown` no-ops are confirmed necessary by `gio save` (`[005]`, `[006]`), `nvim` (`[012]`, `[027]`), and `vim` (`chmod` on `.swp`). Because `setxattr` on `system.posix_acl_access` succeeded (`= 0`) on `/tmp`, Vim's tolerance of FUSE `ENOTSUP` on xattrs remains unverified by this trace and is scheduled for M3 live `fuse`-tier verification (`tasks.md` `4.2`).
6. Keep these exact recorded `QSaveFile`, `gio save`, `nvim`, and `vim -es` traces as the seed fixtures for the M3 editor-save conformance test suite (`INV-FUSE-04`).

## Spec and design impact

- Updated `openspec/changes/google-drive-streaming-app/design.md` §2 (`upload_queue.target_drive_id`) and §4 (Writes & uploads, Atomic editor saves & temp junk) to fix the close-vs-rename attribution (`QSaveFile` closes before rename, while `gio save` closes after rename), split non-directory overwrites on whether `src` has complete local content on disk (covering already-uploaded `QSaveFile` temps) vs clean uncached/partially cached Drive nodes, add immutable `target_drive_id` for detached `trash` ops and `op_generation` mismatch cleanup, restrict reattachment strictly to rename-away saves (not ordinary `unlink`), and add the rule that `Open(O_WRONLY)` without `O_TRUNC`, `Write`, or `Setattr(size)` never triggers hydration or marks dirty.
- Updated `openspec/changes/google-drive-streaming-app/tasks.md` 4.1–4.2 to match the verified close-vs-rename ordering, `target_drive_id`, `INV-FUSE-04` branches, and the live `fuse`-tier Vim `ENOTSUP` xattr verification.
- `drive-streaming-mount/spec.md`: None (observable behavior requirement already covers all patterns).
