# Spike S01: `go-fuse` kernel invalidations vs `inotifywait`

## Question

From `tasks.md` 0.1: How do `hanwen/go-fuse/v2/fs` kernel invalidation calls (`NotifyEntry`, `NotifyContent`, `NotifyDelete`) interact with `inotifywait -m` on a live FUSE3 mount, and which events propagate to directory or file watchers?

## Environment

- OS / Kernel: Omarchy Linux, kernel `7.3.6-11-omarchy`
- FUSE: `fusermount3` `3.18.3`
- Go: `go1.27.4 linux/amd64`, `github.com/hanwen/go-fuse/v2` `v2.12.1`
- Watcher: `inotifywait` `4.26.0`

## Method

1. Mounted an in-memory `hanwen/go-fuse/v2/fs` filesystem at a temporary directory under `/tmp/omagdrive-s01.*` (`EntryTimeout=2s`, `AttrTimeout=2s`, `NegativeTimeout=0`, `fsname=omagdrive`, `subtype=omagdrive`).
2. Pre-populated `existing.txt` (`"version 1\n"`) and `to-delete.txt` (`"bye\n"`), then warmed the kernel dcache and page cache by running `cat "$MNT/existing.txt"` and `stat "$MNT/existing.txt" "$MNT/to-delete.txt"`.
3. Started `timeout 15s inotifywait -m -e all_events "$MNT" "$MNT/existing.txt" "$MNT/to-delete.txt"`.
4. From a background goroutine (outside any FUSE callback, per `INV-FUSE-01`), triggered four remote mutations in sequence and read/statted immediately within the 2-second TTL:
   - `create`: added `remote-new.txt` and called `rootNode.NotifyEntry("remote-new.txt")`.
   - `modify-content`: updated `existing.txt` to `"version 2 (updated remotely)\n"` and called `existingInode.NotifyContent(0, 0)`.
   - `modify-entry`: updated `existing.txt` to `"version 3 (entry invalidated)\n"` and called `rootNode.NotifyEntry("existing.txt")`.
   - `delete`: removed `to-delete.txt` and called `rootNode.NotifyDelete("to-delete.txt", childInode)`.
5. Unmounted cleanly and verified no stale mount remained.

## Observed result

- Mount entry in `/proc/self/mountinfo`:
  `fuse.omagdrive omagdrive rw,user_id=1000,group_id=1000,max_read=131072`
- `create` (`rootNode.NotifyEntry("remote-new.txt")`):
  - Returned `errno=2` (`ENOENT`, because `NegativeTimeout=0` meant no negative dentry was cached).
  - Emitted zero `inotify` events on `$MNT` (no `IN_CREATE`).
  - `cat "$MNT/remote-new.txt"` immediately returned `"created remotely"`.
- `modify-content` (`existingInode.NotifyContent(0, 0)`):
  - Returned `errno=0`.
  - Emitted zero `inotify` events on `$MNT` or `$MNT/existing.txt` (no `IN_MODIFY` or `IN_ATTRIB`).
  - `cat "$MNT/existing.txt"` immediately returned `"version 2 (updated remotely)"` within the 2-second TTL (confirming kernel page cache invalidation).
- `modify-entry` (`rootNode.NotifyEntry("existing.txt")`):
  - Returned `errno=0`.
  - Emitted zero `inotify` events on `$MNT` or `$MNT/existing.txt`.
  - `cat "$MNT/existing.txt"` immediately returned `"version 3 (entry invalidated)"`.
- `delete` (`rootNode.NotifyDelete("to-delete.txt", childInode)`):
  - Returned `errno=0` (`childLive=true`).
  - Emitted `/tmp/.../to-delete.txt DELETE_SELF` on the file watch, and zero `IN_DELETE` events on the parent directory watch (`$MNT`).
  - `stat "$MNT/to-delete.txt"` immediately returned `No such file or directory` within the 2-second TTL.

## Decision

- Keep calling `NotifyContent` on live file inodes for remote content updates, `NotifyDelete` on live parent/child inodes for remote deletes, and `NotifyEntry` for remote renames or creations when a negative dentry might exist, always from the async sync goroutine (`INV-FUSE-01`, `INV-FUSE-02`).
- Treat `ENOENT` returned by `NotifyEntry` or `NotifyDelete` as benign (expected when the kernel has no cached dentry for that name).
- Do not promise live directory-level `inotify` auto-refresh in Folio for remote creates, renames, or deletes, because Linux FUSE invalidation notifications drop kernel cache state without emitting parent-directory `IN_CREATE`/`IN_DELETE`/`IN_MODIFY` events. Remote changes appear immediately on the next lookup, directory read, or `F5` refresh in Folio (while file-level watches receive `DELETE_SELF` on `NotifyDelete`).

## Spec and design impact

- Updated `openspec/changes/google-drive-streaming-app/design.md` §4 (Timeouts & page cache) and Risks to record the verified `NotifyEntry`/`NotifyContent`/`NotifyDelete` and `inotify` behavior and benign `ENOENT` return code.
- Updated `openspec/changes/google-drive-streaming-app/specs/drive-streaming-mount/spec.md` scenario "Reflecting remote Drive changes locally" to state exact verified behavior (visible on next directory read/refresh, with `DELETE_SELF` on file-level watches and no parent-directory `inotify` synthesis).
