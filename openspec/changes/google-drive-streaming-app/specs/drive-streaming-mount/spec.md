# Spec Delta

## Purpose

Mounts the user's Google Drive at `~/GoogleDrive` as a local virtual filesystem that streams file contents on demand, supports full two-way sync, handles Google Workspace web documents and trash safely, and starts automatically on login.

## ADDED Requirements

### Requirement: Automatic mount at ~/GoogleDrive
The system SHALL mount the authenticated user's Google Drive at `~/GoogleDrive` automatically on desktop session login, create the directory if missing, refuse to mount over a non-empty directory, and keep it mounted independently of whether the desktop application window is open.

#### Scenario: Auto-mount on login
- **WHEN** the user signs in to their desktop session with a connected Google Drive account
- **THEN** the background service mounts `~/GoogleDrive` without launching the GUI window
- **AND** files and folders from Google Drive appear under `~/GoogleDrive`

#### Scenario: Recovery from a stale mountpoint
- **WHEN** the background service starts after an unclean shutdown left `~/GoogleDrive` in a broken mount state
- **THEN** the service detaches the stale mountpoint before mounting `~/GoogleDrive` cleanly

#### Scenario: Refusing to mount over a non-empty folder
- **WHEN** `~/GoogleDrive` already contains local files before the mount starts
- **THEN** the service refuses to mount over those files and reports an actionable error so local data is never hidden

#### Scenario: Closing the GUI window does not unmount
- **WHEN** the user closes the OmaGDrive window while `~/GoogleDrive` is mounted
- **THEN** `~/GoogleDrive` remains mounted and active transfers continue in the background

### Requirement: Persistent metadata browsing without full download
The system SHALL index the user's My Drive folder hierarchy in the background after initial sign-in without downloading file contents ahead of time, and SHALL persist that metadata locally so the Drive tree remains browsable across offline reboots.

#### Scenario: Browsing a multi-terabyte Drive
- **WHEN** the user opens a folder in `~/GoogleDrive` containing large remote files
- **THEN** directory entries, sizes, and modification times are shown immediately without downloading file contents

#### Scenario: Browsing offline after reboot
- **WHEN** the machine reboots with no internet connection and the user lists folders under `~/GoogleDrive`
- **THEN** indexed folders and filenames remain visible from local metadata without failing or hanging

### Requirement: Stable handling of duplicate and POSIX-illegal Drive names
The system SHALL expose duplicate Google Drive filenames in the same folder under stable distinct local names without swapping paths of open files, and SHALL safely escape Drive names that are invalid on POSIX filesystems.

#### Scenario: Stable disambiguation of duplicate filenames
- **WHEN** Google Drive contains two non-trashed items with identical names in the same folder and a third duplicate later arrives
- **THEN** the first-seen item retains the plain name and each later duplicate receives the lowest unused numbered suffix without reassigning existing items' local names

#### Scenario: Escaping POSIX-illegal characters and oversized names
- **WHEN** a Drive item's name contains `/`, is `.` or `..`, or exceeds 255 bytes
- **THEN** the mount exposes a valid deterministic escaped local name while preserving the original Drive name for remote operations

### Requirement: On-demand streaming reads with bounded LRU cache
The system SHALL download only the requested byte ranges or file contents when an uncached file in `~/GoogleDrive` is opened and read, storing streamed data in a local cache bounded by a configurable size limit measured by actual allocated disk blocks.

#### Scenario: Streaming a large uncached file on demand
- **WHEN** an application reads bytes from an uncached file in `~/GoogleDrive`
- **THEN** the system fetches the needed content on demand and serves the read without downloading sibling files

#### Scenario: Evicting unpinned streaming cache entries when cap is reached
- **WHEN** total allocated disk space for unpinned cached files exceeds the configured cache limit
- **THEN** the system evicts least-recently-used clean unpinned closed files until clean cache usage is within the limit
- **AND** open file handles, pinned files, and unsynced local edits are never evicted (unsynced local edits are permitted to temporarily exceed the configured cache limit until uploaded and clean)

#### Scenario: Streaming open unpinned files exceeding the cache cap in aggregate
- **WHEN** one or more open, clean, unpinned files are being read and aggregate clean unpinned cache usage exceeds the configured streaming cache limit after closed clean blobs are evicted
- **THEN** reads continue to succeed by reclaiming previously read clean chunks across those open files in LRU order via a sliding window (keeping open handles intact and never evicting unsynced edits or pinned files)
- **AND** once handles close, remaining cached chunks are retained while aggregate usage is within the limit and evicted in LRU order only as needed to meet the limit

#### Scenario: Reading an uncached file while offline
- **WHEN** an application attempts to read an uncached online-only file while offline
- **THEN** the read fails promptly with an I/O error instead of hanging indefinitely

### Requirement: Two-way file synchronization and editor save preservation
The system SHALL synchronize local creates, edits, renames, moves, and metadata updates inside `~/GoogleDrive` back to Google Drive, preserve Drive file identity across common editor atomic save patterns, ignore transient editor junk files, and pull remote changes incrementally.

#### Scenario: Creating and editing a local file
- **WHEN** the user creates or modifies a file in `~/GoogleDrive` and closes it
- **THEN** the system queues the change locally and uploads it to Google Drive in the background

#### Scenario: Full overwrite does not download uncached file first
- **WHEN** an application opens an uncached remote file with truncation (`O_TRUNC` or truncate to zero) to replace its entire contents
- **THEN** the system writes the new contents locally and uploads them without downloading the old remote file bytes first

#### Scenario: Preserving file identity across rename-over and rename-away saves
- **WHEN** an editor saves via write-temp-then-rename-over or via rename-away-then-create (such as Vim or Emacs backup saves)
- **THEN** the system updates the existing Google Drive file content in place so its Drive file identity and share links are preserved

#### Scenario: Keeping transient editor temp files local
- **WHEN** an editor creates transient swap, lock, or probe files (such as `.swp`, `*~`, `4913`, `.~lock.*#`, or `.goutputstream-*`)
- **THEN** the system does not upload those transient files to Google Drive

#### Scenario: Rejecting writes to read-only Drive files up front
- **WHEN** a Drive file is not editable by the user
- **THEN** the mount exposes it with read-only permissions and rejects write attempts immediately with a permission error

#### Scenario: Resolving an edit conflict detected before upload commit
- **WHEN** a locally modified file is about to commit its upload and the pre-commit revision check shows the remote file changed since the local base revision
- **THEN** the system preserves both versions by uploading the conflicting local copy alongside the original with a conflict timestamp suffix and refreshing the original from remote
- **AND** because Google Drive API v3 provides no conditional `If-Match` upload header, a concurrent remote edit landing strictly between the pre-commit check and upload commit cannot be atomically rejected (relying on Google Drive's native revision history on `drive.google.com` to preserve the superseded content)

#### Scenario: Reflecting remote Drive changes locally
- **WHEN** a file is added, renamed, modified, or trashed on Google Drive from another device
- **THEN** incremental sync updates the local metadata and invalidates affected kernel dentries and page cache so the change appears on the next lookup, directory read, or `F5` refresh (with file-level watchers receiving `DELETE_SELF` on remote deletes; parent-directory `inotify` events are not synthesized by Linux FUSE)

### Requirement: Zero-download safe Drive Trash handling
The system SHALL map both file manager trash operations and direct `unlink`/`rm` deletions on `~/GoogleDrive` to Google Drive Trash via the sync queue without downloading uncached file contents and SHALL never issue permanent remote deletes.

#### Scenario: Trashing an uncached remote file in Folio
- **WHEN** the user moves an uncached file in `~/GoogleDrive` to Trash via the file manager
- **THEN** the system queues a Drive trash operation without downloading the file's bytes

#### Scenario: Deleting via shell rm maps to Drive Trash
- **WHEN** the user runs `rm` on a file or directory inside `~/GoogleDrive`
- **THEN** the system queues a Drive trash operation instead of permanently deleting the remote file

#### Scenario: Emptying local Trash never permanently deletes remote files
- **WHEN** the user empties Trash or deletes an entry inside the mount's `.Trash-$UID` directory
- **THEN** the system only forgets the local trash entry and leaves the item in Google Drive Trash where it can be restored or emptied on `drive.google.com`

### Requirement: Google Workspace web shortcut stubs
The system SHALL expose native Google Workspace files and Drive shortcuts as read-only local stub files (`.gdoc`, `.gsheet`, `.gslides`, and `.glink` for other Workspace types and shortcuts) whose reported size matches their JSON stub length, rejecting content overwrites and incompatible extension renames.

#### Scenario: Listing Google Workspace documents and shortcuts
- **WHEN** a Drive folder contains a Google Doc, Sheet, Slide, Form, or Drive shortcut
- **THEN** they appear in `~/GoogleDrive` with `.gdoc`, `.gsheet`, `.gslides`, and `.glink` extensions respectively

#### Scenario: Rejecting raw writes and invalid extension renames on stubs
- **WHEN** a local program attempts to overwrite a `.gdoc` stub directly, rename a temp file over it, or rename `Report.gdoc` to `Report.docx`
- **THEN** the mount rejects the operation with a permission error while still allowing same-extension rename, move, and trash operations
