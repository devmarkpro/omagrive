# Spec Delta

## Purpose

Manages Google Drive OAuth2 authorization using the user's own Google Cloud Desktop OAuth client credentials, storing and refreshing access tokens securely outside dotfiles configuration and isolating local data per account.

## ADDED Requirements

### Requirement: Guided OAuth2 loopback authorization
The system SHALL authenticate with Google Drive using an OAuth2 Desktop PKCE loopback flow where the user supplies their own Google Cloud OAuth Client ID and Client Secret, guided to publish the consent screen to **In production** so personal Gmail refresh tokens do not expire weekly, with at most one active sign-in flow timing out after 5 minutes.

#### Scenario: Signing in with Google Cloud OAuth credentials
- **WHEN** the user enters a valid Google Cloud Desktop OAuth Client ID and Client Secret and starts sign-in
- **THEN** the system opens the Google OAuth consent URL in the default browser, receives the authorization code on a temporary localhost loopback port, exchanges it for access and refresh tokens, and records the signed-in Google account identity and email

#### Scenario: Canceling, denying, or timing out browser authorization
- **WHEN** the user denies consent, cancels sign-in, or does not complete browser authorization within 5 minutes
- **THEN** the system closes the loopback listener, keeps the disconnected state, and reports an actionable error message

### Requirement: Secure credential and token persistence outside config
The system SHALL persist OAuth client secrets and tokens under the user's local state directory (`0600` owner-only permissions) rather than dotfiles configuration, and SHALL automatically refresh expired access tokens without user intervention.

#### Scenario: Credential and token file permissions on save
- **WHEN** OAuth client credentials or tokens are saved after sign-in or refresh
- **THEN** they are written atomically with `0600` permissions inside the local state directory while non-secret settings remain separate in the config directory

#### Scenario: Automatic token refresh during background sync
- **WHEN** the access token expires while `~/GoogleDrive` is mounted
- **THEN** the background service refreshes the token using the stored refresh token and resumes Drive operations without prompting the user

#### Scenario: Handling revoked or expired refresh tokens
- **WHEN** Google rejects the stored refresh token (for example, access revoked or the OAuth consent screen was left in Testing mode past 7 days)
- **THEN** the service pauses remote sync, keeps pending local operations queued and already-pinned local files readable, and reports an authentication-required state in the desktop app and Folio status

#### Scenario: Recovering by signing in again to the same account
- **WHEN** the user starts a new sign-in from the authentication-required state and completes authorization for the same Google account
- **THEN** the system stores the refreshed tokens, preserves all queued pending operations across the transition, and automatically resumes remote sync and queued operations

### Requirement: Per-account isolation and safe sign-out
The system SHALL namespace local metadata indexes and cached blobs per Google account, and SHALL let users sign out by revoking tokens with Google (best effort when online), clearing local tokens, unmounting `~/GoogleDrive`, warning before discarding any queued remote operations or unsynced/open dirty files, and letting the user choose whether to keep or delete local account data.

#### Scenario: Signing out with no pending operations or dirty files
- **WHEN** the user disconnects their Google Drive account with no queued remote operations and no dirty or open-for-write local files, and chooses to keep or remove local data
- **THEN** the system attempts remote token revocation when online, clears stored OAuth tokens, unmounts `~/GoogleDrive`, applies the chosen local data cleanup, and returns the app to the setup state

#### Scenario: Warning on sign-out with pending operations or open dirty files
- **WHEN** the user attempts to disconnect while any durable remote operations remain queued (file uploads, renames, moves, trash operations, or timestamp updates) OR while any local files are dirty or still open for writing before entering the queue
- **THEN** the system warns the user about all pending operations and unsynced/open dirty files, explains that deleting local account data discards those unsynced changes permanently (while keeping local data retains them for a future sign-in), and requires explicit confirmation before proceeding

#### Scenario: Switching to a different Google account
- **WHEN** the user signs out of Account A and later signs in to Account B
- **THEN** Account B uses its own isolated metadata index and blob storage so Account A's files, pins, and upload queue are never mixed into Account B
