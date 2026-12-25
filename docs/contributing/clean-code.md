# Clean code

Rules every change follows across the repository. Repository-specific architecture, build commands, and invariants live in [AGENTS.md](../../AGENTS.md).

## Before writing code

- **Reuse first.** Search for an existing helper, type, component, or pattern before adding one. A second copy of logic that already exists is a bug waiting to diverge.
- **Build only what is asked.** No speculative options, config for values that never change, or scaffolding "for later". No interface with a single implementation unless it is a genuine seam or test boundary.
- **Fix the root cause** in the shared function every caller goes through, not a bandaid at the single call site named in a bug report.

## Modules and layers

- **One responsibility per file and per type.** If describing a file needs "and", it is two files.
- **Split a growing file when it splits cleanly.** There is no arbitrary line limit. When part of a file stands on its own responsibility, extract it into a sibling module instead of appending to it, ideally in a separate `refactor` commit. When no clean split exists, leave it whole.
- **Layers stay in their lane.** UI renders state and dispatches intents; transport handlers parse and serialize wire formats; core/services own domain logic; stores own persistence. Keep decisions pure and unit-testable, separate from I/O.
- **Prefer ready-made over hand-rolling.** Order: existing repository code, standard library / platform framework, an already-installed dependency, then a mature external library.

## Functions and types

- **Short functions at one level of abstraction.** A function either orchestrates named steps or performs one step, not both. Extract helpers when nesting or length obscures intent.
- **Early return** over deep `if`/`else` nesting.
- **Make illegal states unrepresentable.** Use typed enums/constants and explicit structs over loose flags, optional pairs, or magic strings.
- **No magic values.** Name constants once, next to the code that owns them.
- **Pure where possible.** Pass data in and return results; keep mutation and global state at the edges.

## Readability

- **Names say intent**, not type or mechanics. Booleans read as questions (`isConnected`, `hasPending`).
- **Comments explain why**, never restate what the code does.
- **Delete dead code.** No commented-out code, unused parameters, stale flags, or unmotivated `TODO`s. Git keeps the history.
- **Errors are never swallowed.** Handle, propagate with context, or log appropriately; ignoring an error requires a brief comment explaining why it is safe.

## Changing existing code

- Leave the code you touch a bit cleaner than you found it, staying inside your change's area. Keep refactors in separate `refactor` commits from behavior changes.
- Prefer deleting and simplifying over adding. The smallest diff that fixes the problem in the right place wins.
- Every changed piece of logic gets a test that would fail without the change; test behavior, not private details.
- For UI changes, capture matching before-and-after screenshots for every affected UI surface (recreate the before state from an unmodified baseline when missing).

## After every change: review, fix, E2E

Once a code change of our own works (its affected tests pass) and before commit, it goes through three stages in order (external PRs go through `/review-pr`):

1. **Review**: three read-only reviewers run in parallel: **correctness** (bugs, regressions, error handling, security, compatibility, and repository invariants in `AGENTS.md`), **completeness** (every affected surface, stale docs/schemas, missing tests/benchmarks), and **refactor** (responsibility splits, layer leaks, missed reuse, language conventions, only suggestions worth their diff). A separate read-only **verifier** then tries to refute each correctness and completeness finding against the actual code, defaulting to `refuted` when reasoning cannot be reproduced.
2. **Fix and cleanup**: one editor in one pass fixes the `confirmed` findings at their root cause, applies the `refactor` suggestions worth their diff (recording skipped ones with one line why), and cleans up the change's own lines (dead code, duplication, unclear names, redundant comments, unused imports, missed helper reuse); then the affected builds, tests, and benchmarks run once.
3. **End-to-end verification**: one tester walks the flows the change actually touches once (`minimal` or `full`), recording `pass`, `fail`, `preexisting`, or `not_run` with concrete evidence. Real failures get at most one bounded fix → retest round walking only the failed flows.

Docs- or config-only changes with no runtime behavior validate the affected artifacts and skip the full pipeline, reporting E2E as `not_run` with the reason.

### Invoking the workflow

- **Skills (Antigravity / Codex / Claude Code)**: [.agents/skills/after-change/SKILL.md](../../.agents/skills/after-change/SKILL.md) (symlinked at `.claude/skills/after-change`).
- **Claude Code workflow script**: [.claude/workflows/after-change.js](../../.claude/workflows/after-change.js).

Keep both files aligned whenever changing this procedure.

### Worktree and handoff discipline

- Work on a dedicated branch inside a linked git worktree for implementation, builds, tests, and verification rather than accumulating uncommitted changes in a shared checkout.
- Before modifying files with uncommitted edits from another agent, or running tree-wide operations (`git stash`, `reset`, `checkout`, renames, bumps), coordinate first. Never discard, revert, or reformat hunks that are not yours.
- Stop every temporary process you started (servers, watchers, containers started for verification) once done, and confirm none remain.
- Remove a task worktree only after its commits are merged and its status is clean, with no unmerged or other agents' work left inside.
