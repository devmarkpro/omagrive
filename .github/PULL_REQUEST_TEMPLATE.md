## Summary

<!-- Keep this top section short and concrete. It becomes the squash commit message body on main. -->

Linked issue: `Closes #N` / `Part of #N` / `Fixes #N` / `Refs #N`

What changed:
-

## OpenSpec and invariants

- OpenSpec change / `tasks.md` items covered (if applicable):
- Invariants touched (`docs/invariants.md`, e.g. `INV-FUSE-01`, `INV-DATA-01`, or "None"):

## AI assistance (see `AI_POLICY.md`)

- Tool/model used (or "None"):
- How the change was reviewed and verified by a human:

## Verification

<!-- Test tiers: unit, fuse, gui, drive (manual M1/M3), visual (manual M5). -->

- [ ] Linked GitHub issue (`Closes #N`, `Part of #N`, `Fixes #N`, or `Refs #N`)
- [ ] `openspec validate --all --strict` passes
- [ ] Applicable test tiers pass (`unit` / `fuse` / `gui` / `drive` / `visual`)
- [ ] Reviewed with read-only `pr-reviewer` (`.agents/review-guidelines.md`) and blocking/medium findings resolved
- [ ] Conditional `security-reviewer` (`.agents/security-review-guidelines.md`): ran and resolved / not required (no trigger matched)
- [ ] Local CodeRabbit CLI review run (if installed and authenticated) and valid findings addressed
