---
name: spike-report
description: Document and reconcile an M0 verification spike for OmaGDrive. Use when running any §0 spike (0.1 through 0.5) under openspec/changes/google-drive-streaming-app/ so observed kernel, Folio, or editor behavior is recorded and folded back into design.md and specs in the same PR.
license: MIT
metadata:
  author: omagdrive
  version: "1.0"
---

# M0 Verification Spike Report

Use this workflow for every §0 verification spike (`0.1` through `0.5`) in `openspec/changes/google-drive-streaming-app/tasks.md` (Issue `#2`).

## Safety rules

- Never mount a spike FUSE filesystem at `~/GoogleDrive`. Always use `mktemp -d`.
- Wrap every command touching a FUSE mount in `timeout` (for example `timeout 15s ...`).
- Always clean up the mount with `fusermount3 -uz "$MNT"` in a trap or defer, even on failure.
- Never touch real Google Drive or `~/.local/state/omagdrive/`.

## Steps

1. **Run the spike cleanly** on the target Omarchy machine and capture exact commands, tool versions (`uname -r`, `fusermount3 --version`, `go version`, `folio --version` as relevant), and observed output.
2. **Write the spike record** at `openspec/changes/google-drive-streaming-app/spikes/S0<N>-<slug>.md` with this structure:
   - **Question:** exact assumption from `tasks.md` §0 being tested.
   - **Environment:** OS/kernel/tool versions.
   - **Method:** exact reproducible commands or minimal harness used.
   - **Observed result:** concrete syscalls, events, stdout/stderr, or exit codes (not paraphrased guesses).
   - **Decision:** what OmaGDrive will do based on the observation.
   - **Spec and design impact:** either `None (assumption confirmed)` or exact links to the updated sections in `design.md` and `specs/<capability>/spec.md`.
3. **Reconcile in the same PR:**
   - If the observation differs from `design.md` or any spec, update `design.md`, affected `specs/`, and `docs/invariants.md` in the **same PR** before ticking off the task in `tasks.md`. Never defer spec reconciliation to a later PR.
   - For Spike `0.4` (editor saves), keep the recorded `strace` syscall patterns so they can seed the M3 editor-save conformance corpus.
4. **Validate:**
   - Run `openspec validate --all --strict`.
   - Confirm no temporary FUSE mount or `/tmp` test daemon remains running.
