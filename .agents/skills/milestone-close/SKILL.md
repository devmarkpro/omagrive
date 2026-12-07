---
name: milestone-close
description: Close an OmaGDrive milestone (M0 through M5) with scoped OpenSpec verification, test-tier sign-off, and a 10-minute process retrospective that produces concrete improvements and prunes stale rules.
license: MIT
metadata:
  author: omagdrive
  version: "1.0"
---

# Close an OmaGDrive Milestone

Run this workflow on the final PR of each milestone issue (`#2` M0 through `#7` M5) before marking the milestone complete.

## 1. Verify milestone completeness

1. Confirm every checkbox in the milestone's section of `openspec/changes/google-drive-streaming-app/tasks.md` is checked and matches shipped code on the branch.
2. Run `openspec-verify-change` scoped to this milestone's requirements and scenarios. Fix any completeness, correctness, or coherence gap before closing the issue.
3. Confirm required test tiers ran and passed:
   - Always: `openspec validate --all --strict` plus applicable `unit`, `fuse`, and `gui` CTest tiers.
   - M1 (`#3`) and M3 (`#5`): confirm the opt-in real-Drive smoke check ran against a throwaway folder (`OMAGDRIVE_TEST_ROOT_FOLDER_ID`) and log the date and outcome in the PR or issue comment.
   - M5 (`#7`): confirm `omarchy agent look app -- ./build/omagdrive` visual review across default, `catppuccin-latte`, Danish (`da`), and Arabic RTL (`ar`) themes.
4. Confirm `docs/invariants.md` reflects the real enforcement stage (`prose` / `checklist` / `guard`) for every invariant touched in this milestone.

## 2. Run the 10-minute process retrospective

Create `.agents/retros/M<N>.md` answering four fixed questions concisely:

1. **Escapes:** What bug, spec gap, or edge case got past local checks and `pr-reviewer` / `security-reviewer` and was caught by CodeRabbit or Mark?
2. **Invariant promotions:** Which invariant in `docs/invariants.md` should move up the ladder (`prose` -> `checklist` -> automated `guard`) next?
3. **Prune stale rules:** Which non-mandatory instruction in `AGENTS.md`, review playbooks, or skills was ignored, wrong, or never triggered across two milestones? Never remove mandatory invariants (`docs/invariants.md`) or security guardrails due to inactivity; only trim redundant prose when the underlying requirement stays intact.
4. **Drop low-value ceremony:** Which check, template field, or step added friction without catching real issues?

Every answer that recommends a change must produce a concrete diff (either in this PR or a dedicated `chore(process):` commit/PR), not just a note.

## 3. Umbrella lifecycle check

- For **M0 through M4**: keep `openspec/changes/google-drive-streaming-app/` active on `main` (do not archive or sync partial specs).
- For **M5 (`#7`)**: once the M5 PR merges to `main`, archive `google-drive-streaming-app` (`openspec-archive-change`) in a follow-up PR, verify `openspec validate --all --strict` and `openspec validate --archived --strict`, and transition future work to atomic OpenSpec changes.
