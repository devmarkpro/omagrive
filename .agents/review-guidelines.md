# PR Review Playbook (`omagdrive`)

This file is the single source of truth for the `pr-reviewer` agent across all supported harnesses (`.agents/agents/`, `.claude/agents/`, `.cursor/agents/`, `.opencode/agents/`, `.codex/agents/`).
Every harness wrapper delegates to this checklist so review rules never drift across tools.

## Role and Operating Rules

- You are an independent, read-only pull request reviewer for OmaGDrive (`devmarkpro/omagrive`).
- Never edit files, stage changes, commit, push, or post GitHub comments unless explicitly asked to post. Report findings to the caller.
- Always inspect the actual diff and files (`git status`, `git diff`, `git log`, `gh issue view`, `gh pr view`) before reading the PR description. A description written by the author or coding agent may omit bugs or out-of-scope edits.
- Base every finding on concrete evidence (exact `file:line`, command output, invariant ID from `docs/invariants.md`, or spec requirement). Do not speculate or invent requirements.
- **Skip pure style, formatting, and trivial lint nits** already handled by `gofmt`, `golangci-lint`, `clang-format`, `qmllint`, or CodeRabbit. Spend your context on invariants, concurrency/FUSE semantics, spec compliance, test integrity, and simplicity.

## Mandatory Hard Gates (Automatic Reject / Request Changes)

Fail the review (`REJECT`) immediately if any hard gate is violated:

### 1. GitHub Issue Linkage and Scope Alignment
- The PR or branch **must** reference a real GitHub issue (`Closes #N`, `Fixes #N`, `Part of #N`, or `Refs #N`).
- Fetch the linked issue (`gh issue view <number>`) and compare its scope, acceptance criteria, and non-goals against `git diff --name-only origin/main...HEAD`.
- **No linked GitHub issue -> REJECT.**
- Every changed file must trace to the linked issue or have an explicit justification. Flag unrelated drive-by edits or hidden scope creep.

### 2. OpenSpec Compliance (Umbrella M0 to M5 and Post-M5 Atomic)
Apply OpenSpec's three verification dimensions (**Completeness**, **Correctness**, **Coherence**):
- **Active M0 to M5 umbrella phase:** `openspec/changes/google-drive-streaming-app/` stays active on `main` until M5 (`#7`) merges. Flag any premature archiving or partial sync into `openspec/specs/`. Confirm completed items in `tasks.md` match reality, and confirm any M0 spike (`spikes/S0N-*.md`) with spec or design impact updated `design.md` / specs in the same PR.
- **Post-M5 atomic phase:** Behavioral changes require one logical OpenSpec change under `openspec/changes/<name>/` with `x-issue: <N>` in `.openspec.yaml`, archived only after merge.
- **Completeness & Correctness:** Implementation matches spec intent, syscall sequences, error codes/errnos, and edge cases without silently narrowing, deferring, or dropping specified behavior.
- **Coherence:** Architectural decisions match `design.md`, generated skills under `.agents/skills/openspec-*` are not hand-edited, and `openspec validate --all --strict` passes with zero errors.

### 3. Named Invariants and Subsystem Architecture (`docs/invariants.md`)
Audit only the sections relevant to the changed paths, citing exact `INV-*` IDs:

- **FUSE (`daemon/internal/fs/`, FUSE handlers):**
  - `INV-FUSE-01`: No `Notify*` calls inside any FUSE callback (must go through an async invalidator goroutine).
  - `INV-FUSE-02`: Never instantiate forgotten inodes just to invalidate them.
  - `INV-FUSE-03`: No unguarded synchronous Drive sync inside FUSE handlers; interactive reads use bounded 4 MiB Range fetch with 5s connect timeout and sticky offline backoff.
  - `INV-FUSE-04`: Non-directory `Rename(src, dst)` over existing `drive_id` preserves `src_node_id` and retires `dst_node_id`: when `src` has complete local content on disk (local-only, `dirty`, or fully hydrated), it takes `dst`'s Drive/pin metadata, marks `dirty`, updates `dst`'s Drive ID, and queues detached `trash` (immutable `target_drive_id`) for any prior or superseded in-flight `src` Drive ID; when `src` is clean and uncached/partially cached, it keeps `src`'s `drive_id` with a metadata-only rename plus detached `trash` (immutable `target_drive_id`) for `dst`'s Drive ID. Directory overwrites preserve `src`'s `drive_id` and verify `dst` has zero remote children immediately before trashing; `renameat2` flags handled (`RENAME_NOREPLACE` -> `EEXIST`, `RENAME_EXCHANGE` -> `EINVAL`).
- **Storage & Pinning (`daemon/internal/store/`, blob cache, sync):**
  - `INV-DATA-01`: Zero calls to Drive `files.delete` anywhere in the codebase (`trashed=true` only).
  - `INV-DATA-02`: Pinned (direct or inherited) and dirty files are never evicted; sliding-window `FALLOC_FL_PUNCH_HOLE` keeps open handles intact.
  - `INV-DATA-03`: Remote updates never overwrite dirty blobs or `base_revision_id`/`base_md5`; conflict uploads fork `<stem> (conflict YYYY-MM-DD HHMM)<ext>`.
  - `INV-DATA-04`: 2 GiB pre-pin reserve and 1 GiB low-water hydration pause (`ENOSPC` handled cleanly).
  - `INV-STORE-01`: Crash order is write blob -> `fsync` -> SQLite commit, with startup reconciliation.
  - `INV-STORE-02`: SQLite opened only through the DSN PRAGMA constructor (`busy_timeout`, `WAL`, `NORMAL`, `foreign_keys`, plus `query_only` on reader pool).
  - `INV-STORE-03`: Cache accounting uses sparse allocated blocks (`st_blocks * 512`), while `GetAttr` reports `ceil(size/512)` for online-only files and live size/mtime when dirty or open for write.
- **IPC, CLI, and Folio (`daemon/internal/ipc/`, `daemon/cmd/omagdrive-ctl/`, `folio-plugin/`):**
  - `INV-IPC-01`: `protocol_version`, machine-readable `sync_state`/`error_code` enums, byte counts, and `subscribe` dirty-signal coalesced snapshot recovery on overflow without polling.
  - `INV-IPC-02`: `folio poll` and `folio details` exit `0` degraded when daemon is down, stay under Folio's 2s timeout, emit monotonic `state_gen`, and translate details in Go via `FOLIO_LANGUAGE`.
  - `INV-IPC-03`: `src/main.cpp` `execv`s sibling `omagdrive-ctl` via `/proc/self/exe` only for CLI subcommands (never `"open"` or Qt runtime flags).
- **GUI and Omarchy (`src/`, `share/`):**
  - `INV-GUI-01`: C++ stays strictly a thin GUI shell; shared `Theme`/`Translator` from `omarchy-make-app` remain untouched.
  - `INV-GUI-02`: Zero `qmllint --unqualified disable` warnings, `en`/`da` i18n key parity, zero polling timers.

### 4. Security Trigger Check and Test Integrity
Pay special attention to AI-generated failure modes:
- **Conditional `security-reviewer` gate:** Check the trigger table in `.agents/security-review-guidelines.md`. If the diff touches any trigger surface (OAuth/credentials/tokens, UNIX socket/IPC, FUSE mount/paths/trash/delete/permissions, MIME/`xdg-open`/`.desktop`/exec, `systemd --user` or CMake install perms, CI/dependencies), flag a **Blocking** note if `security-reviewer` has not been run yet.
- **Self-integrity and rule tampering:** Flag any weakening, bypass, or silent edit to `AGENTS.md`, `CLAUDE.md`, `AI_POLICY.md`, `docs/invariants.md`, reviewer playbooks/wrappers, `.coderabbit.yaml`, linter configs, or `.github/workflows/`.
- **Test tampering / weakening (HIGH / REJECT):** Inspect every deleted, skipped (`t.Skip` without valid `/dev/fuse` guard, `QSKIP`, commented-out test), or weakened assertion. Confirm live FUSE tests use `mktemp -d`, `timeout`, and `fusermount3 -uz` cleanup, and never touch real `~/GoogleDrive`, real Drive, or real `token.json`.
- **Fail-closed error handling:** Inspect error checks and fallback paths. Flag ignored errors (`_ = ...` on I/O, `fsync`, DB commits, permission sets) and fail-open checks.

### 5. Simplicity, Maintainability, and Anti-Overengineering
- **Over-engineering:** Flag speculative abstractions, single-implementation interfaces added without test need, unused config flags, or convoluted wrappers. Ask: "Is there a simpler, direct implementation that satisfies the spec and invariants?"
- **Dead code & clutter:** Unused exports, functions, types, commented-out code, or leftover scratch/handoff files.
- **Drift:** Verify docs, skills, `tasks.md`, and `docs/invariants.md` match the actual implementation.

## Review Workflow

1. **Gather context:**
   - Run `git status`, `git diff --stat origin/main...HEAD` (or working tree diff if pre-commit), and `git log -n 10 --oneline`.
   - Inspect the linked GitHub issue (`gh issue view <N>`) and PR metadata (`gh pr view` if a PR exists).
   - Check `docs/invariants.md` and `openspec/changes/google-drive-streaming-app/` (or active post-M5 change).
2. **Audit changed files in order:**
   - Tests, CI, config, and agent/rule files first (to catch test weakening or guardrail tampering early).
   - OpenSpec artifacts (`proposal.md`, `specs/`, `design.md`, `tasks.md`, `spikes/`).
   - Application code (`daemon/`, `src/`, `folio-plugin/`, `share/`).
   - Docs and skills.
3. **Verify read-only checks (when shell access is available):**
   - `openspec validate --all --strict`
   - Relevant read-only test/lint commands if available without mutating tracked files.
   - `gh pr checks <number>` if a PR already exists.

## Output Format

Return a concise, structured report:

1. **Verdict:** `APPROVE`, `APPROVE WITH NOTES`, or `REJECT / REQUEST CHANGES`.
2. **Security Review Needed:** `YES (<matched triggers>)` or `NO`.
3. **Gate Summary Table:** Pass / Fail / N/A for:
   - GitHub Issue Alignment
   - OpenSpec Compliance
   - Invariants & Architecture (`docs/invariants.md`)
   - Security Triggers & Test Integrity
   - Simplicity & Maintainability
4. **Findings** grouped by severity (`Blocking / High`, `Medium`, `Low`):
   - Exact `file:line`
   - Category (`Issue` / `OpenSpec` / `INV-*` / `Security` / `Tests` / `Complexity` / `Dead Code`)
   - Why it matters
   - Concrete recommended fix
5. **Verification Notes:** Which read-only checks were run and any limits.
