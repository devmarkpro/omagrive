# Spec Delta

## Purpose

Provides the **OmaGDrive** desktop application in the Omarchy launcher for setup, live sync monitoring, pinned-item management, and cache settings, paired with a fast headless CLI for Folio, scripts, and agents.

## ADDED Requirements

### Requirement: Omarchy desktop app conventions and keyboard navigation
The **OmaGDrive** application SHALL appear in the Omarchy app launcher, follow the active Omarchy theme (light and dark), Hyprland corner rounding, and Omarchy language live (shipping English and Danish catalogs with RTL layout mirroring), and provide a consistent keyboard map (`?` for shortcuts, `Q` to close the window while the daemon keeps running, `Space` for Sync Now, `Escape` to dismiss dialogs/overlays).

#### Scenario: Switching Omarchy theme and language live
- **WHEN** the user changes the Omarchy theme or language while OmaGDrive is open
- **THEN** the window updates its palette, light/dark mode, corner rounding, translated strings, and RTL mirroring immediately without restarting

#### Scenario: Using keyboard shortcuts outside text fields
- **WHEN** no text field has focus and the user presses `?`, `Space`, or `Q`
- **THEN** `?` opens the shortcut overlay (`Escape` dismisses it), `Space` triggers Sync Now when connected, and `Q` closes the OmaGDrive window without stopping the background mount

#### Scenario: Disabling bare-key shortcuts while typing
- **WHEN** a text input field in the OAuth setup or cache limit dialog has keyboard focus
- **THEN** single-key shortcuts such as `Q`, `Space`, and `?` do not fire while typing

### Requirement: Setup, status, pinned items, pause, and cache controls in the GUI
The **OmaGDrive** window SHALL show a guided OAuth setup view when disconnected (including setting the Google Cloud consent screen to **In production**), and when connected SHALL display mount and sync status, active download/upload counts, pinned vs streaming cache disk usage in GiB, the list of pinned items with unpin controls, and controls to adjust the cache cap, pause/resume sync, sync now, or open `~/GoogleDrive`.

#### Scenario: Guided setup when disconnected
- **WHEN** the user opens OmaGDrive before connecting a Google Drive account
- **THEN** the window displays step-by-step instructions (including publishing the OAuth consent screen to **In production**), fields for Client ID and Client Secret, and a Sign In button

#### Scenario: Monitoring sync state and pinned items when connected
- **WHEN** the user opens OmaGDrive with a connected account
- **THEN** the window displays the signed-in email, mount status (`~/GoogleDrive`), sync state and pending download/upload counts, disk space used by pinned files versus streaming cache in GiB, and the list of directly pinned items

#### Scenario: Pausing sync keeps interactive browsing working
- **WHEN** the user pauses sync from OmaGDrive or the CLI
- **THEN** background uploads, remote change polling, and pin hydration pause while interactive reads in `~/GoogleDrive` continue to work

#### Scenario: Adjusting the streaming cache limit
- **WHEN** the user changes the streaming cache cap in GiB (for example, from 10 GiB to 5 GiB)
- **THEN** the app sends the updated limit in bytes to the background daemon and persists it, triggering LRU eviction of unpinned cache entries above the new limit

#### Scenario: Recovering from a stopped or outdated background daemon
- **WHEN** OmaGDrive starts and the background daemon is not running or reports an incompatible protocol version
- **THEN** the window displays an actionable status banner offering to enable and start (or restart) the user service

### Requirement: Headless CLI without a display server
The system SHALL provide headless CLI subcommands (`status`, `pin`, `unpin`, `link`, `open-doc`, `sync`, `pause`, `resume`, `folio poll|details|pin|unpin|link`, `--help`, `--version`) accessible through `omagdrive <cmd>` (and directly via `omagdrive-ctl <cmd>`), running without a display server, supporting `--json` output with byte counts, and exiting 0 on success or 1 with diagnostics on stderr.

#### Scenario: Querying status in JSON without a display
- **WHEN** a script or agent runs `omagdrive status --json` with no display environment
- **THEN** the command connects to the background daemon, prints structured JSON status (protocol version, connection, mount, sync state, transfer counts, cache usage in bytes, pinned count) to stdout, and exits 0

#### Scenario: Pinning and unpinning paths from the CLI
- **WHEN** a user or plugin runs `omagdrive pin ~/GoogleDrive/Projects` or `omagdrive unpin ~/GoogleDrive/Projects`
- **THEN** the command forwards the path(s) to the daemon, returns once queued or completed, prints confirmation (or JSON when `--json` is passed), and exits 0 on success or 1 with a clear error on stderr

#### Scenario: Opening a Workspace stub in the browser
- **WHEN** `omagdrive open-doc <stub-file>` runs on a `.gdoc`, `.gsheet`, `.gslides`, or `.glink` file
- **THEN** it reads the embedded Google Drive URL and launches the default browser via `xdg-open` without requiring Qt display initialization

#### Scenario: Handling an unreachable background daemon in the CLI
- **WHEN** a user or script runs a daemon control command (`status`, `pin`, `unpin`, `link`, `sync`, `pause`, `resume`) while `omagdrive-daemon` is not running
- **THEN** the CLI exits 1 with an actionable error on stderr

#### Scenario: Degraded Folio plugin commands and standalone stub opening
- **WHEN** `omagdrive-daemon` is not running and Folio runs `folio poll` or `folio details`, or a user runs `open-doc` on a local stub file
- **THEN** `folio poll` exits 0 with `"actions": []` plus the stopped state via whichever `places` or `section` field Spike `0.3` selects (omitting the sidebar entry only if `~/GoogleDrive` does not exist), `folio details` exits 0 with `[]`, and `open-doc` launches the browser standalone without requiring the daemon
