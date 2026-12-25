---
name: after-change
description: Review, fix, clean up, and end-to-end verify a finished code change of our own before commit (external PRs use /review-pr). Use after affected tests pass or when explicitly asked to run the after-change workflow.
---

# After change

Run the repository's **Review → Fix & Cleanup → E2E** workflow using the session's available subagent and shell tools. This is an instruction-driven skill; it stays aligned with `.claude/workflows/after-change.js` without requiring that script to execute.

## Scope and inputs

Resolve the repository root from the current working directory. Read its [AGENTS.md](../../../AGENTS.md), [clean-code guide](../../../docs/contributing/clean-code.md#after-every-change-review-fix-e2e), and any local instructions for the directories touched by the diff. Resolve all repository paths against that root.

Accept ordinary language or an object with:

- `change`: what changed and which flows to verify; default to this task's committed and uncommitted work.
- `base`: comparison ref; default to `origin/main` (fall back to `@{upstream}`, `dev`, or `HEAD` when unavailable, and state which ref was used).
- `e2e`: `minimal` or `full`; default to `minimal`, using `full` for cross-cutting runtime changes, packaging/deployment changes, or an explicit `full` request.
- `dir`: absolute path to the repository or linked git worktree when not invoked from it.

Record the absolute worktree path, base commit, owned files/hunks, prerequisite tests already run, and changed flows. Inspect `git diff <base>` and `git status --short`, including new untracked files. The diff is candidate scope, not permission to touch another agent's work. Do not reset, checkout, or stash work to obtain a clean diff.

For docs- or config-only changes with no runtime behavior, validate the affected artifacts and report E2E as `not_run` with the reason; skip the full review pipeline. Behavior-changing configuration still requires applicable checks. Finish prerequisite affected tests before reviewing code, or explicitly disclose why they cannot run.

## Review

Run **three read-only subagents in parallel** when delegation is available; otherwise perform the three reviews yourself and disclose the fallback. Respect concurrency limits and reuse finished agents for later phases when helpful.

Give every reviewer the same absolute worktree path, base commit, owned scope, change description, and pointers to `AGENTS.md` and `docs/contributing/clean-code.md`. Reviewers must **not** edit files, commit, start processes, or spawn further agents.

| Reviewer | Focus |
| --- | --- |
| **Correctness** | Concrete bugs, regressions, edge cases, concurrency/lifecycle safety, resource leaks, error handling, security, backwards compatibility, and every invariant documented in `AGENTS.md` for the touched area. |
| **Completeness** | Every affected surface/caller, schemas/configs/manifests/docs made stale by the change, missing behavioral tests, benchmarks, or required validation checks described in `AGENTS.md`. |
| **Refactor** | Responsibility splits, oversized files/functions that split cleanly, layer leaks, missed reuse of existing helpers, dead code, and language/workspace conventions from `AGENTS.md` and `clean-code.md`. Only suggestions worth their diff. |

Each finding includes: `file`, `line` (when available), `severity` (`high`, `medium`, or `low`), `summary`, `failure_scenario` (concrete inputs/state and the wrong result, or for a refactor the cost of leaving it as is), and `fix`. Empty results are valid. Style preferences alone are not defects.

After all three reviews finish, run **one read-only adversarial verifier** to try to **refute** each correctness and completeness finding against the actual code:

- Default to `refuted` when the claimed failure scenario cannot be reproduced in the code.
- Deduplicate findings that share a root mechanism (keep the most concrete scenario).
- Return `confirmed` and `refuted`, each with quoted code evidence or reason.
- Keep `refactor` suggestions separate (neither silently dropped nor promoted to bugs).
- Disclose unavailable evidence. If a reviewer or verifier fails, retry or perform that angle yourself — missing output is never a clean empty review.

## Fix and cleanup

Assign **one editor** ownership of the scoped files/hunks, or do the editing yourself. Tell any editor it is not alone in the codebase: preserve other agents' edits and adapt to them. Reviewers stay read-only, and subagents never commit or merge.

In **one pass**:

1. Fix each `confirmed` finding at its root cause (smallest correct fix).
2. Apply the `refactor` suggestions worth their diff; skip the rest with a one-line reason each.
3. Clean up the change's own lines per `docs/contributing/clean-code.md`: dead code, duplication, unclear names, comments that restate the code or no longer match it, unused imports, and missed reuse of existing helpers. Keep unrelated work out.

Run the affected builds, tests, benchmarks, and checks defined in `AGENTS.md` for whichever directories/modules the diff touched. Reuse still-valid results; rerun when new edits or failures warrant it. Do not proceed to E2E with unresolved build or test failures.

## E2E

Give **one tester** (or yourself) the final change, the exact changed flows, and the E2E mode (`minimal` or `full`).

- Walk each flow once using the verification commands and environments documented in `AGENTS.md` for the touched surfaces (e.g., affected build/test targets, local smoke check of changed endpoints/services, applicable integration suites, UI E2E tests, or artifact/lint validation).
- For UI changes, capture matching before-and-after screenshots for every affected UI surface (recreate the before state from an unmodified baseline if not captured before editing).
- Track every temporary process started for verification and stop only task-owned processes when done.
- Edit an existing test only when it matches behavior this change intentionally alters, and list each such edit with its reason; otherwise a failing test is a regression and must be reported as `fail`.
- Record each check as `{surface, flow, result, detail}` where `result` is `pass`, `fail`, `preexisting`, or `not_run`. Use `preexisting` only with evidence it fails without this change; explain every `not_run` clearly.

If any check returns `fail`, run **at most one** bounded fix → retest round: apply the smallest root-cause fix, rerun affected unit/build checks, and re-walk **only the failed flows**. If still failing, report unresolved failures honestly instead of calling the change green.

## Report and handoff

Report concisely with:

- **Review**: `confirmed` findings and disposition; `refuted` findings and why; any incomplete review work.
- **Fix**: fixes, cleanups, and refactors applied; suggestions skipped and why; exact builds, tests, and benchmarks run with their results.
- **E2E**: each check's `surface`, `flow`, `result`, and observed evidence; checks `not_run` and why.
- **UI evidence**: matching before-and-after screenshots for affected UI surfaces, or `none — no UI changed`.
- **Next**: readiness to commit, any unresolved failures or material skipped fixes, and confirmation that task-owned processes were stopped.

Do not label missing validation as passed. Only the coordinator performs git commit/merge/push, and only when explicitly authorized. Keep `docs/contributing/clean-code.md`, this `SKILL.md`, and `.claude/workflows/after-change.js` aligned when updating this workflow.
