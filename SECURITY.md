# Security Policy

## Reporting a vulnerability

Please do not report security vulnerabilities through public GitHub issues.

Use [GitHub Security Advisories](https://github.com/devmarkpro/omagrive/security/advisories/new) on this repository to report a vulnerability privately.
Include a description of the issue, reproduction steps, affected component (`omagdrive-daemon`, `omagdrive-ctl`, `omagdrive`, or `folio-plugin`), and any security invariant affected.

We will acknowledge your report within 7 days and coordinate a fix before public disclosure.

## Security guarantees

OmaGDrive is designed around these guarantees (tracked in `docs/invariants.md`):

- Credential isolation (`INV-SEC-01`, `INV-SEC-02`): OAuth client secrets and tokens live only in `~/.local/state/omagdrive/credentials.json` and `token.json`, written atomically with `0600` permissions, outside `~/.config/`. Secrets are never logged or emitted over IPC.
- OAuth loopback hardening (`INV-SEC-03`): OAuth2 authorization binds strictly to `127.0.0.1:0`, enforces PKCE and cryptographic `state` validation, allows one flow in flight, and times out after 5 minutes.
- Local IPC and unmount boundaries (`INV-SEC-04`): The daemon UNIX socket lives in `$XDG_RUNTIME_DIR/omagdrive/daemon.sock` inside a `0700` directory. `unmount-stale` verifies `/proc/self/mountinfo` and only unmounts `~/GoogleDrive` when its filesystem type is `fuse.omagdrive`.
- Workspace stub launcher safety (`INV-SEC-05`): `omagdrive-ctl open-doc` strictly parses `.gdoc`/`.gsheet`/`.gslides`/`.glink` JSON, permits only `https://` URLs, and invokes `xdg-open` directly without shell interpolation.
- No permanent remote deletion (`INV-DATA-01`): The daemon never calls Google Drive `files.delete`. Local unlinks and trash moves only move items to Google Drive Trash (`trashed=true`).

If you find any bypass to these guarantees, please report it privately through a GitHub Security Advisory.
