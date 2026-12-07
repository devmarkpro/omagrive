# Contributing to OmaGDrive

OmaGDrive is a Linux desktop app for Omarchy that mounts Google Drive at `~/GoogleDrive` via FUSE3 with a bounded streaming cache, offline pinning, and Folio integration.

## Prerequisites

OmaGDrive targets Arch / Omarchy Linux.

- Go 1.26+ (project developed on Go 1.27.4)
- CMake and `base-devel`
- Qt 6 (`qt6-base`, `qt6-declarative`, `qt6-svg`, `qt6-wayland`)
- `fuse3` and `xdg-utils`
- [OpenSpec CLI](https://github.com/Fission-AI/OpenSpec) 2.x (`openspec`)
- Optional for local review and hooks: `coderabbit` CLI, `golangci-lint`, `lefthook`, `actionlint`
- Required if using Claude Code with `.claude/settings.json` sandboxing enabled: `bubblewrap` and `socat` (missing either causes Claude Code to fail closed because `failIfUnavailable` is `true`)

## Architecture and repository layout

One CMake repository builds three binaries plus desktop integration files:

- `daemon/`: Go module building `omagdrive-daemon` (FUSE3, SQLite WAL, Drive API v3, OAuth2, UNIX socket IPC) and `omagdrive-ctl` (CLI, Folio plugin backend, `open-doc`, `unmount-stale`).
- `src/`: Thin C++/Qt Quick GUI shell (`omagdrive`) built with the `omarchy-make-app` conventions.
- `folio-plugin/`: Folio file manager plugin manifest and `en`/`da` catalogs.
- `share/`: `.desktop` entries, custom MIME XML, icon, and `systemd --user` service template.
- `tests/`: Offscreen Qt/QML tests and `test_cli.py`.
- `docs/invariants.md`: Named engineering invariants referenced across reviews, tests, and linters.
- `openspec/`: Specs, project config (`openspec/config.yaml`), and active/archived changes.
- `.agents/`: Single-source review playbooks (`review-guidelines.md`, `security-review-guidelines.md`), canonical project skills (`skills/`), milestone retros (`retros/`), and Antigravity agent wrappers (`agents/`).
- `.claude/`, `.cursor/`, `.opencode/`, `.codex/`: Thin read-only reviewer wrappers pointing to `.agents/` playbooks (and `.claude/skills/` symlinks to `.agents/skills/`).

## Spec-Driven Development (OpenSpec workflow)

OmaGDrive uses OpenSpec under the `spec-driven` schema.

### Phase 1: M0 through M5 umbrella lifecycle (current)

The initial application design lives in `openspec/changes/google-drive-streaming-app/` (merged in PR #1) and is delivered across milestone issues `#2` (M0) through `#7` (M5):

1. Keep `openspec/changes/google-drive-streaming-app/` active on `main` across M0 through M5. Do not sync partial capabilities into `openspec/specs/` or archive early.
2. Break large milestones into reviewable PRs. Intermediate PRs reference `Part of #N` and check off the `tasks.md` items they complete. The final PR for a milestone uses `Closes #N`.
3. For M0 spikes (`#2`), write each result in `openspec/changes/google-drive-streaming-app/spikes/S0N-<topic>.md` and update `design.md` or specs in the same PR whenever observed behavior differs from assumptions.
4. When implementation changes a design decision, update `design.md` in the same PR rather than drifting silently from the spec.
5. Before closing a milestone issue, run `openspec-verify-change` scoped to that milestone's section, record any required manual tier results (real-Drive smoke at M1/M3, visual review at M5), and write a short retro in `.agents/retros/M<N>.md`.
6. Once M5 (`#7`) merges, archive `google-drive-streaming-app` into `openspec/changes/archive/` and populate `openspec/specs/`.

### Phase 2: Post-M5 atomic lifecycle

After M5 is archived, follow the standard atomic OpenSpec loop:

1. Open or reference a GitHub issue first.
2. Propose one logical capability change under `openspec/changes/<change-name>/` with `x-issue: <N>` in `.openspec.yaml`.
3. Implement on a feature branch, keeping specs updated if scope shifts (`openspec-update-change`).
4. Merge the PR carrying both the change folder and implementation, then archive (`openspec-archive-change`) in a follow-up PR so `openspec/specs/` always matches shipped behavior.

Do not hand-edit generated OpenSpec skills under `.agents/skills/openspec-*`. Put project rules in `openspec/config.yaml` and `AGENTS.md`.

## Test tiers

Tests are grouped by environment needs (registered under CTest labels once M0 scaffolds the build):

- `unit`: Pure-logic and mock-Drive Go unit tests (`go test -race`). Always runs locally and in CI.
- `fuse`: Live FUSE3 kernel mount tests (requires `/dev/fuse`, uses temporary `mktemp -d` mountpoints). Runs locally and on GitHub-hosted Linux VMs, and skips cleanly in containers without `/dev/fuse`.
- `gui`: Offscreen Qt/QML tests (`QT_QPA_PLATFORM=offscreen`), `qmllint`, i18n parity, and `tests/test_cli.py`. Always runs locally and in CI.
- `drive`: Opt-in real-Drive smoke tests at M1 and M3. Never runs in CI, and requires explicit `OMAGDRIVE_TEST_ROOT_FOLDER_ID` pointing at a dedicated throwaway folder or test account.
- `visual`: Local `omarchy agent look app -- ./build/omagdrive` checks across default, light (`catppuccin-latte`), Danish (`da`), and Arabic RTL (`ar`) themes for M5 GUI PRs.

## Pre-PR review pipeline

Never commit directly to `main`. The `Main` branch ruleset requires pull requests, squash merges, resolved review threads, and passing required checks (`ci-gate` and `Conventional Commits`).

Before opening or updating a pull request, run these steps in order:

1. **Deterministic checks:** run `openspec validate --all --strict` plus all applicable build, lint, `go test -race`, and CTest tiers.
2. **`pr-reviewer` (always, fresh read-only context):** review the diff against `.agents/review-guidelines.md` and resolve all blocking and medium findings.
3. **`security-reviewer` (conditional, fresh read-only context):** check the trigger matrix in `.agents/security-review-guidelines.md`. Run it whenever the diff touches OAuth/credentials/tokens, UNIX socket/IPC, FUSE mount/path/trash/delete/permissions, MIME/`xdg-open`/`.desktop`/subprocess execution, `systemd --user` or CMake install permissions, or CI/dependencies. Skip when none of those surfaces changed.
4. **Local CodeRabbit CLI review (when available):** if `coderabbit` CLI is installed and authenticated, run a local review via `.agents/skills/coderabbit-review/SKILL.md` and fix valid findings before pushing.

## Commit messages and pull requests

- Link every PR to a GitHub issue (`Closes #N`, `Fixes #N`, `Part of #N`, or `Refs #N`).
- Use [Conventional Commits](https://www.conventionalcommits.org/) for commits and PR titles, since PRs are squash-merged with the PR title and body as the commit message.
- Preferred scopes: `daemon`, `ctl`, `gui`, `folio`, `spec`, `ci`, `docs`, `process`.
- Keep the first section of the PR description short and focused on what changed and why, so squash commit history stays readable.
- Resolve all review threads before merging.

## Continuous process improvement

At the end of each milestone (`M0` through `M5`), spend 10 minutes writing `.agents/retros/M<N>.md` (using the `milestone-close` skill) answering four questions:

1. What escaped the local checks and reviewers to CodeRabbit or human review?
2. Which invariant in `docs/invariants.md` can move up the enforcement ladder (prose -> checklist -> automated guard)?
3. Which non-mandatory rule in `AGENTS.md` or a skill was ignored, wrong, or unused across two milestones and should be trimmed or deleted (without removing mandatory invariants in `docs/invariants.md` or security guardrails)?
4. Which piece of ceremony is not paying for itself and should be dropped?

Land process updates under `chore(process):` commits so `git log --grep='(process)'` stays a clear changelog of how the workflow evolved.

## AI-assisted contributions

AI tools are welcome under [AI_POLICY.md](AI_POLICY.md). A human contributor remains accountable for every line submitted and notes meaningful AI tool usage in the PR description.
