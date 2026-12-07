# Spec Delta

## Purpose

Integrates `~/GoogleDrive` directly into Omarchy's Folio file manager with a guaranteed sidebar entry and live sync status, right-click "Keep Downloaded", "Remove Local Copy", and "Copy Drive Link" actions, translated Columns-view status rows, and browser opening for Google Workspace web stubs.

## ADDED Requirements

### Requirement: Guaranteed Folio sidebar entry and live sync status
The Folio plugin SHALL decorate Folio's automatic Home sidebar row for `~/GoogleDrive` via `places` (confirmed in Spike `0.3`) with a monochrome icon, surface non-normal states (`syncing`, `paused`, `offline`, `low disk`, `sign in needed`, `error`, `stopped`) using `places` status and tone while leaving up-to-date clean, emit a changing state generation to refresh Columns details, and hide actions when the daemon is unreachable.

#### Scenario: Normal synced state in Folio sidebar
- **WHEN** `~/GoogleDrive` is mounted and up to date
- **THEN** Folio's sidebar shows `~/GoogleDrive` with the Google Drive icon, no cluttering status label, and all applicable actions enabled

#### Scenario: Active sync, low disk, or auth error in Folio sidebar
- **WHEN** the daemon is syncing, paused, offline, low on disk space, or requires re-authentication
- **THEN** the Folio plugin poll reports the corresponding `places` status and `tone` (`warning`/`error`/`quiet`) and updates its state token so file details refresh

#### Scenario: Daemon stopped while mount folder exists
- **WHEN** `~/GoogleDrive` exists and `omagdrive-daemon` is unreachable
- **THEN** `folio poll` exits 0, emits `"actions": []`, and includes `places` with `"status": "stopped"` and `"tone": "quiet"` without crashing or stalling Folio

#### Scenario: Mount folder absent
- **WHEN** `~/GoogleDrive` does not exist
- **THEN** `folio poll` exits 0 and emits `{}` (without `"actions"` or `"places"`) without crashing or stalling Folio

### Requirement: Right-click Keep Downloaded, Remove Local Copy, and Copy Drive Link actions
The Folio plugin SHALL invoke the installed CLI binary directly by configured absolute path to expose **Keep Downloaded** and **Remove Local Copy** in the main right-click menu and **Copy Drive Link** under Share for items inside `~/GoogleDrive/`, returning immediately once pin/unpin operations are queued.

#### Scenario: Right-clicking a file or folder to Keep Downloaded
- **WHEN** the user selects one or more files or folders under `~/GoogleDrive/` in Folio and clicks **Keep Downloaded**
- **THEN** the plugin queues the pin via the CLI, returns promptly without blocking Folio during download, and displays a translated notice confirming the action

#### Scenario: Right-clicking files or folders to Remove Local Copy
- **WHEN** the user selects one or more files or folders under `~/GoogleDrive/` in Folio and clicks **Remove Local Copy**
- **THEN** the CLI evaluates each selected item individually in strict precedence order: (1) any item (file or folder) with a pinned ancestor is skipped with its own direct pin left intact (never entering partial cleanup) and produces an inherited-pin notice, plus an explicit unsynced-edits error if it is also a dirty single file; (2) any remaining dirty single file is never queued and produces an explicit unsynced-edits error even in a mixed selection alongside eligible items; (3) any non-ancestor-pinned folder (directly pinned or unpinned cached) queues partial cleanup clearing only its own direct pin (if set) and removing clean no-longer-effectively-pinned copies while retaining dirty and still-pinned descendants; (4) eligible clean non-ancestor-pinned files queue removal
- **AND** eligible items in a mixed selection are still queued while reporting every skipped dirty file's unsynced-edits error (and any inherited-pin notice) explicitly to the user, and any post-queue failure surfaces via the daemon error state in Folio and OmaGDrive

#### Scenario: Copying a Google Drive web link
- **WHEN** the user selects a single item under `~/GoogleDrive/` in Folio and clicks **Share > Copy Drive Link**
- **THEN** the plugin returns Folio's `copy` and `notice` fields for a synced item, or returns a clear error notice if the file has not been uploaded to Google Drive yet

### Requirement: Translated per-file sync state in Folio Columns details view
The Folio plugin SHALL provide a fast details command (completing well within Folio's 2-second timeout) showing a `Google Drive` row in Folio's Columns details pane with status values translated according to `FOLIO_LANGUAGE`.

#### Scenario: Inspecting an item's sync state in Columns view
- **WHEN** the user selects an item under `~/GoogleDrive/` in Folio's Columns layout
- **THEN** the details column displays a `Google Drive` row with its current state translated for `FOLIO_LANGUAGE` (`Online only`, `Downloaded (pinned)`, `Cached`, `Downloading`, `Waiting to upload`, `Uploading`, `Conflict`, `Read-only`, or `Error`)

### Requirement: Opening Google Workspace stubs in the default web browser
The installation SHALL register custom MIME types for `.gdoc`, `.gsheet`, `.gslides`, and `.glink` files (without declaring them as subclasses of JSON or plain text) bound to a desktop handler (`omagdrive-ctl open-doc %f`) that opens the stub's Google Drive URL in the user's default web browser.

#### Scenario: Double-clicking a Google Workspace stub in Folio
- **WHEN** the user double-clicks a `.gdoc`, `.gsheet`, `.gslides`, or `.glink` file inside `~/GoogleDrive/` in Folio
- **THEN** Folio launches the registered stub handler and opens the corresponding Google Drive URL in the default browser instead of opening raw JSON in LibreOffice Writer or a text editor
