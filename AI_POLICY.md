# AI Contribution Policy

OmaGDrive welcomes AI-assisted contributions.
This policy sets out what we expect when coding agents or LLMs help create issues, specs, code, tests, or documentation.

## AI assistance is welcome

You are welcome to use coding agents and LLMs (such as Google Antigravity, Claude Code, Codex, OpenCode, or Cursor) to research, draft specs, write code, write tests, or edit documentation.
This repository ships `AGENTS.md`, `docs/invariants.md`, `openspec/`, contributor skills, `pr-reviewer`, and `security-reviewer` so AI-assisted changes hold up on a kernel-facing desktop app.

## Human accountability

A human contributor owns every line submitted:

- Read, understand, and verify the full diff before opening a pull request.
- Run the applicable build, lint, static-guard, and test tiers locally, and confirm that new or changed tests actually fail when the underlying behavior breaks.
- Never submit code that bypasses an invariant in `docs/invariants.md` without an explicit spec and design update.
- Answer maintainer review questions yourself in your own words. Using AI to edit grammar or clarity in your own reply is fine, but do not paste unreviewed AI replies.
- Ensure contributed code complies with the repository's MIT license and does not copy incompatible third-party code.

## Local system and data safety (hard rules for agents)

OmaGDrive mounts a live FUSE3 filesystem and syncs with Google Drive. Agents working in this repository must never:

- Read, print, log, or commit the user's real `~/.local/state/omagdrive/credentials.json` or `token.json`.
- Mount, modify, or delete files inside the user's real `~/GoogleDrive` or real Google Drive account during automated tests.
- Run `systemctl --user` against the user's live `omagdrive-daemon.service` during automated tests.
- Run opt-in Drive smoke tests unless a human explicitly exports `OMAGDRIVE_TEST_ROOT_FOLDER_ID` targeting a dedicated throwaway folder or test account.

All live FUSE tests must use a temporary `mktemp -d` mountpoint, isolated `OMAGDRIVE_STATE_DIR` / `OMAGDRIVE_CONFIG_DIR` / `OMAGDRIVE_MOUNT` paths, `timeout` guards, and `fusermount3 -uz` cleanup.

## Required workflow for AI-assisted PRs

Every AI-assisted pull request must:

1. Link an existing GitHub issue (`Closes #N`, `Fixes #N`, `Part of #N`, or `Refs #N`) and stay within its scope.
2. Follow `CONTRIBUTING.md`, `docs/invariants.md`, and the OpenSpec workflow.
3. Pass the pre-PR review pipeline: deterministic checks, the read-only `pr-reviewer` agent (`.agents/review-guidelines.md`), the conditional `security-reviewer` agent (`.agents/security-review-guidelines.md`) whenever a trigger surface is touched, and a local CodeRabbit CLI review when installed and authenticated.
4. Fill out `.github/PULL_REQUEST_TEMPLATE.md`, including the short AI assistance note.

## What is not accepted

- Unsolicited pull requests opened autonomously by bots or agents with no human reviewing and owning the change.
- Unverified AI-generated bug reports or security advisories that a human has not reproduced.
- Drive-by refactoring, speculative abstractions, or weakened/deleted tests introduced to make CI green.

## Disclosure

When AI tools meaningfully assisted with your pull request, include a brief note in the PR description naming the tool or model used, what it helped with, and how you verified the change.
Disclosure helps reviewers focus their attention and never lowers or raises the bar compared to any other contribution.

## Enforcement

Maintainers may close pull requests or issues that violate this policy (such as unlinked autonomous submissions or diffs the author cannot explain) without extended review.
If you think a closure was a mistake, reply on the issue or pull request and a maintainer will take another look.
