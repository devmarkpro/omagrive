# AGENTS.md

OmaGDrive is a Linux desktop application for Omarchy that mounts Google Drive at `~/GoogleDrive` via FUSE3 with a bounded streaming cache, eviction-immune offline pinning, and Folio integration.
It targets Arch/Omarchy Linux only.

## Start here (read before planning or editing)

1. Read `CONTRIBUTING.md`, `AI_POLICY.md`, and `docs/invariants.md`.
2. Check `openspec/changes/google-drive-streaming-app/` (active M0 to M5 umbrella plan) and `openspec/specs/` (shipped specs once archived).
3. Check the linked GitHub issue (`gh issue view <N>`) before writing code or opening a PR.

## Architecture map

One CMake repository builds three compiled binaries plus desktop assets:

- `omagdrive-daemon` (`daemon/cmd/omagdrive-daemon`, Go, ~90% of code): FUSE3 mount (`hanwen/go-fuse/v2/fs`), SQLite WAL index (`modernc.org/sqlite`), Google Drive API v3 + OAuth2 PKCE loopback, sparse LRU cache + offline pinning, two-way sync, UNIX socket JSON-RPC IPC, `systemd --user` `Type=notify`.
- `omagdrive-ctl` (`daemon/cmd/omagdrive-ctl`, Go): headless CLI, Folio plugin backend (<2s timeout, `FOLIO_LANGUAGE`), standalone `open-doc` MIME handler, and `unmount-stale`.
- `omagdrive` (`src/`, C++/Qt Quick/QML): thin Omarchy GUI shell following the `omarchy-make-app` skill (untouched shared `Theme`/`Translator`, zero polling, live theme/rounding/i18n).
- Desktop assets: `folio-plugin/`, `share/mime/packages/omagdrive.xml`, `share/applications/`, `share/systemd/user/`.

Once M0 (`#2`) scaffolds `daemon/` and `src/`, subsystem-specific rules will also live in `daemon/AGENTS.md` and `src/AGENTS.md`.

## Commands and test tiers

During M0 through M5, all build and test entrypoints unify behind CMake/CTest (once M0 lands):

```bash
openspec validate --all --strict       # Validate OpenSpec artifacts (available now)
bin/build                              # Build omagdrive, omagdrive-daemon, omagdrive-ctl
bin/test -V                            # Run default test suite
ctest --test-dir build -L unit         # Fast pure-logic + mock-Drive Go unit tests
ctest --test-dir build -L fuse         # Live FUSE3 kernel mount tests (requires /dev/fuse)
ctest --test-dir build -L gui          # Offscreen Qt/QML tests + qmllint + CLI tests
ctest --test-dir build -L drive        # Opt-in real-Drive smoke tests (manual only)
```

For GUI changes in M5, also run `omarchy agent look app -- ./build/omagdrive` locally across default, light (`catppuccin-latte`), Danish (`da`), and Arabic RTL (`ar`) themes.

## Non-negotiable invariants and safety rules

Every invariant has a stable ID in `docs/invariants.md`. Reference the ID in tests, code comments, and reviews instead of duplicating prose.

Core rules every agent must obey:

- Never run tests or commands against the user's real `~/GoogleDrive`, live Google Drive account, or active `systemd --user` service. Live Drive smoke tests require explicit opt-in via `OMAGDRIVE_TEST_ROOT_FOLDER_ID` pointing at a dedicated throwaway folder or test account.
- Never read, print, log, or commit `~/.local/state/omagdrive/credentials.json` or `token.json` (`INV-SEC-01`, `INV-SEC-02`).
- Never call Drive `files.delete` anywhere in code; deletions must use `trashed=true` (`INV-DATA-01`).
- Never call FUSE `Notify*` from inside a FUSE handler or instantiate forgotten inodes (`INV-FUSE-01`, `INV-FUSE-02`).
- Always wrap shell commands touching a live FUSE mount in `timeout`, mount live tests under `mktemp -d` (never `~/GoogleDrive`), isolate daemon paths via `OMAGDRIVE_STATE_DIR` / `OMAGDRIVE_CONFIG_DIR` / `OMAGDRIVE_MOUNT`, and clean up with `fusermount3 -uz` on timeout or panic.
- Keep C++ strictly to the thin GUI shell (`INV-GUI-01`). Follow the global `omarchy-make-app` skill for GUI code.

## OpenSpec and milestone workflow

- During M0 through M5 (`#2` to `#7`), `openspec/changes/google-drive-streaming-app/` stays active on `main`. Do not archive it or sync partial capabilities into `openspec/specs/` until M5 merges.
- Split large milestones into reviewable PRs (`Part of #N`, final PR `Closes #N`) and check off the covered items in `tasks.md` in each PR.
- Record every M0 spike under `openspec/changes/google-drive-streaming-app/spikes/S0N-<topic>.md` and reconcile any spec or design impact in the same PR.
- After M5 merges, archive `google-drive-streaming-app` and switch to one atomic OpenSpec change per behavioral capability.
- Use Conventional Commits with scopes `daemon`, `ctl`, `gui`, `folio`, `spec`, `ci`, `docs`, or `process`. Never commit directly to `main`.

## Mandatory pre-PR review pipeline

Every PR must link a GitHub issue (`Closes #N`, `Fixes #N`, `Part of #N`, or `Refs #N`) and pass these layers in order before opening or updating the PR:

1. **Deterministic checks:** run all applicable local build, lint, static-guard, test-tier, and `openspec validate --all --strict` checks.
2. **`pr-reviewer` subagent (always, fresh read-only context):** uses `.agents/review-guidelines.md`. Wrappers live in `.agents/agents/pr-reviewer.md`, `.claude/agents/pr-reviewer.md`, `.cursor/agents/pr-reviewer.md`, `.opencode/agents/pr-reviewer.md`, and `.codex/agents/pr-reviewer.toml`. Resolve all blocking and medium findings.
3. **`security-reviewer` subagent (conditional, fresh read-only context):** run whenever the diff touches any trigger listed in `.agents/security-review-guidelines.md` (OAuth/tokens/credentials, UNIX socket/IPC, FUSE mount/paths/trash/delete/permissions, MIME/`xdg-open`/`.desktop`/subprocess exec, `systemd --user` or CMake install permissions, or CI workflows/dependencies). Skip when none of those surfaces are touched.
4. **Local CodeRabbit CLI review (when installed and authenticated):** follow `.agents/skills/coderabbit-review/SKILL.md` to catch CodeRabbit findings locally before pushing.

## Skills

Canonical project skills live under `.agents/skills/` (symlinked into `.claude/skills/`):

- `coderabbit-review`, `coderabbit-autofix`, `coderabbit-config`, `coderabbit-secure`: installed via `npx skills add coderabbitai/skills` (tracked in `skills-lock.json`).
- `openspec-*`: generated by OpenSpec CLI; do not hand-edit them (configure rules in `openspec/config.yaml`).
- `spike-report`: M0 spike documentation and spec reconciliation template.
- `milestone-close`: milestone verification, exit checklist, and 10-minute process retro.
- `omarchy-make-app` (global): GUI shell conventions, theming, i18n, and visual review.
