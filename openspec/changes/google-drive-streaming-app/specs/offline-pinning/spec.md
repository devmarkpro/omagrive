# Spec Delta

## Purpose

Lets users mark individual files or entire folders inside `~/GoogleDrive` as "Keep Downloaded" so they remain permanently cached on local disk, immune to streaming cache eviction, guarded against exhausting free disk space, and usable offline across reboots, and revert them with "Remove Local Copy".

## ADDED Requirements

### Requirement: Pinning files and folders as Keep Downloaded
The system SHALL allow users to mark any file or folder inside `~/GoogleDrive` as pinned ("Keep Downloaded"), returning immediately once queued while hydrating the file or all non-Workspace descendant files in the background.

#### Scenario: Pinning a single file
- **WHEN** the user requests "Keep Downloaded" on an online-only file in `~/GoogleDrive`
- **THEN** the system records the pin, returns promptly once queued, downloads its full content with checksum verification, and reports its status as downloaded and pinned once complete

#### Scenario: Pinning a folder recursively
- **WHEN** the user requests "Keep Downloaded" on a folder in `~/GoogleDrive`
- **THEN** the folder and every file inside its subtree become effectively pinned and download to local disk in the background

#### Scenario: Pinning an already-pinned item or Workspace stub is a safe no-op
- **WHEN** the user requests "Keep Downloaded" on a file that is already pinned and hydrated, or on a `.gdoc`/`.gsheet`/`.gslides`/`.glink` stub
- **THEN** the operation succeeds without redownloading unchanged content or failing

### Requirement: Eviction immunity and free-disk space guard
The system SHALL strictly exclude pinned files from streaming cache size limits and LRU eviction, and SHALL protect local disk space by checking available capacity before pinning and pausing hydration at a low-disk-space threshold.

#### Scenario: Heavy streaming does not evict pinned files
- **WHEN** the user pins a file or folder and subsequently streams unpinned files exceeding the configured streaming cache cap
- **THEN** the streaming cache evicts only unpinned entries and every pinned file remains fully present on local disk

#### Scenario: Guarding against insufficient free disk space
- **WHEN** the user requests "Keep Downloaded" on a folder whose estimated size exceeds available free disk space minus a safety reserve, or disk space drops below the low-water mark during hydration
- **THEN** the system refuses the pin (or pauses active hydration) and surfaces an actionable low-disk-space status in the app and Folio without breaking local metadata writes

### Requirement: Automatic hydration and move semantics for pinned folders
The system SHALL automatically download newly created, updated, or moved-in files inside any pinned folder subtree, and SHALL demote files moved out of a pinned subtree to normal cached entries unless directly pinned.

#### Scenario: New remote file added to a pinned folder
- **WHEN** another device uploads a new file into a folder the user has pinned as "Keep Downloaded"
- **THEN** the system automatically downloads the new file locally and keeps it immune from streaming cache eviction

#### Scenario: Moving an unpinned item into a pinned folder
- **WHEN** an unpinned file or folder is moved (locally or remotely) into a pinned folder subtree
- **THEN** the moved items inherit the pinned state and queue full local hydration automatically

#### Scenario: Remote modification of a pinned file
- **WHEN** a pinned file is modified on Google Drive from another device
- **THEN** the system downloads the updated revision locally so the offline copy stays current

#### Scenario: Moving a file out of a pinned folder
- **WHEN** a file that is not directly pinned is moved out of a pinned subtree into an unpinned folder
- **THEN** the file loses its inherited pin and becomes eligible for normal streaming cache eviction without deleting it from Google Drive

### Requirement: Full offline access and editing for pinned items
The system SHALL serve fully hydrated pinned files ("downloaded and pinned") completely from local disk when offline, including after a system reboot, SHALL fail promptly without returning partial content if opened offline before hydration completes, and SHALL queue offline edits to pinned files for upload when connectivity returns.

#### Scenario: Opening a hydrated pinned file offline after reboot
- **WHEN** the system boots with no network connection and the user opens a pinned file that previously completed hydration ("downloaded and pinned")
- **THEN** the file opens and reads completely from local disk with zero network access

#### Scenario: Opening a pinned file before hydration completes
- **WHEN** the user opens a newly pinned file while hydration is still in progress
- **THEN** if online, reads fetch needed chunks on demand with normal read timeouts; if offline, reads fail promptly with an I/O error rather than returning partial or silent zero-filled content

#### Scenario: Editing a pinned file offline and reconnecting
- **WHEN** the user edits and saves a pinned file while offline and network connectivity later returns
- **THEN** the edited content remains readable offline immediately and uploads to Google Drive automatically after reconnecting

### Requirement: Removing local copy to free disk space
The system SHALL allow users to invoke "Remove Local Copy" on any pinned or merely cached file or folder (when not blocked by a pinned ancestor) to free its clean local disk space while preserving unsynced local edits, preserving any child item's own direct pin, and never deleting items from Google Drive.

#### Scenario: Removing local copy of a clean pinned or cached file with no pinned ancestor
- **WHEN** the user invokes "Remove Local Copy" on a synced directly pinned file or a merely cached unpinned file that has no pinned ancestor folder
- **THEN** the system removes its local copy from disk, clears any direct pin on that file, and keeps the file visible as online-only in `~/GoogleDrive`

#### Scenario: Refusing to discard unsynced edits on a single file
- **WHEN** the user invokes "Remove Local Copy" on a single file with pending local edits that have not uploaded yet
- **THEN** the system refuses to delete the unsynced local copy and returns a clear error stating that unsynced changes exist

#### Scenario: Unpinning a folder with dirty or directly pinned descendants
- **WHEN** the user invokes "Remove Local Copy" on a pinned folder that contains clean descendants, dirty descendants, or directly pinned child files or folders (including clean files inside a directly pinned child folder)
- **THEN** the system clears only the folder's own direct pin, deletes local blobs strictly for clean descendants that are no longer effectively pinned after clearing that pin, keeps dirty descendants locally until uploaded, preserves every directly pinned child and all descendants beneath directly pinned child folders, and reports counts of any kept items

#### Scenario: Refusing removal of a file inside a pinned ancestor folder
- **WHEN** the user invokes "Remove Local Copy" on an item whose ancestor folder is pinned
- **THEN** the system refuses removal, informs the user that the item inherits its pin from the pinned ancestor folder, and keeps its local copy intact unless that ancestor folder itself is unpinned
