export const meta = {
  name: 'after-change',
  description: 'Review, fix and clean up a finished code change of our own in one pass, then end-to-end verify it (docs/contributing/clean-code.md)',
  whenToUse: 'After every code change of our own once its affected tests pass, before commit (external PRs use /review-pr). Run it from the repository or linked worktree. args: {change: what changed and which flows to verify, base?: git ref (default origin/main), e2e?: "minimal" | "full", dir?: the worktree path when not run from it}',
  phases: [
    { title: 'Review', detail: 'correctness, completeness and refactor reviewers in parallel, then one adversarial verifier' },
    { title: 'Fix', detail: 'one editor: confirmed findings, worthwhile refactors, cleanup pass, one rerun of affected checks' },
    { title: 'E2E', detail: 'the changed flows end-to-end once; a fixed failure is walked again alone' },
  ],
}

const input = typeof args === 'string' ? { change: args } : (args ?? {})
const change = input.change ?? 'the uncommitted and unpushed change in this worktree'
const base = input.base ?? 'origin/main'
const e2e = input.e2e === 'full' ? 'full' : 'minimal'
const where = input.dir
  ? `in the git worktree ${input.dir}: run every command there (\`cd ${input.dir} && …\` in each call, or \`git -C ${input.dir}\`) and use absolute paths under it`
  : 'in the current directory (the repository or git worktree)'
const scope = `The change: ${change}
Its diff: \`git diff ${base}\` (committed and uncommitted) plus the new files \`git status --short\` lists, ${where}. Read AGENTS.md, docs/contributing/clean-code.md, and any local instructions for the directories touched by the diff. Touch nothing outside that worktree and no other agent's work.`

const FINDING = {
  type: 'object',
  properties: {
    file: { type: 'string' },
    line: { type: 'integer' },
    severity: { type: 'string', enum: ['high', 'medium', 'low'] },
    summary: { type: 'string' },
    failure_scenario: { type: 'string', description: 'concrete inputs or state and the wrong result; for a refactor, what it costs to leave as is' },
    fix: { type: 'string' },
  },
  required: ['file', 'severity', 'summary', 'failure_scenario', 'fix'],
}
const FINDINGS = { type: 'object', properties: { findings: { type: 'array', items: FINDING } }, required: ['findings'] }

const VERDICTS = {
  type: 'object',
  properties: {
    confirmed: { type: 'array', items: FINDING },
    refuted: { type: 'array', items: { type: 'object', properties: { summary: { type: 'string' }, why: { type: 'string' } }, required: ['summary', 'why'] } },
  },
  required: ['confirmed', 'refuted'],
}

const FIXED = {
  type: 'object',
  properties: {
    applied: { type: 'array', items: { type: 'string' } },
    skipped: { type: 'array', items: { type: 'object', properties: { item: { type: 'string' }, why: { type: 'string' } }, required: ['item', 'why'] } },
    tests: { type: 'string', description: 'which builds, tests, benchmarks, and checks ran and their exact results' },
  },
  required: ['applied', 'skipped', 'tests'],
}

const CHECKS = {
  type: 'object',
  properties: {
    checks: {
      type: 'array',
      items: {
        type: 'object',
        properties: {
          surface: { type: 'string' },
          flow: { type: 'string' },
          result: { type: 'string', enum: ['pass', 'fail', 'preexisting', 'not_run'], description: 'preexisting: broken the same way without this change, with evidence' },
          detail: { type: 'string', description: 'observed evidence; for fail/preexisting the symptom, for not_run why' },
        },
        required: ['surface', 'flow', 'result', 'detail'],
      },
    },
  },
  required: ['checks'],
}

// Review and verification always run on Opus or above, whatever model started the session.
const REVIEW_MODEL = 'opus'

const REVIEWERS = [
  {
    name: 'correctness',
    text: 'Lens: correctness: concrete bugs, regressions, edge cases, concurrency/lifecycle safety, resource leaks, error handling, security, backwards compatibility, and every invariant documented in AGENTS.md for the touched area. Report only real defects with a concrete failure scenario; style nits are not findings.',
  },
  {
    name: 'completeness',
    text: 'Lens: completeness: every affected surface and caller, schemas/configs/manifests/docs made stale by the change, missing behavioral tests, benchmarks, or required validation checks defined in AGENTS.md. Report only real gaps; style nits are not findings.',
  },
  {
    name: 'refactor',
    text: 'Lens: refactor (docs/contributing/clean-code.md): responsibility splits, oversized files/functions that split cleanly, layer leaks, missed reuse of existing helpers, dead code, and repository language/workspace conventions from AGENTS.md. Only suggestions worth their diff.',
  },
]

phase('Review')
const reviews = await parallel(REVIEWERS.map((r) => () =>
  agent(`Review a code change, read-only (edit nothing). ${r.text}
${scope}
Most important first. Return an empty list when there is nothing.`,
    { label: `review:${r.name}`, phase: 'Review', schema: FINDINGS, model: REVIEW_MODEL })))
const [bugs, gaps, refactors] = reviews.map((r) => r?.findings ?? [])
const found = [...bugs, ...gaps]
let confirmed = []
let refuted = []
if (found.length) {
  const verdict = await agent(`Verify review findings on a code change, read-only. For each finding, read the actual code and try to refute it: is the failure scenario real in this code? Default to refuted when you can't reproduce the reasoning. Merge duplicates that share a root mechanism.
${scope}
Findings:
${JSON.stringify(found, null, 2)}`, { label: 'verify', phase: 'Review', schema: VERDICTS, model: REVIEW_MODEL })
  confirmed = verdict?.confirmed ?? found
  refuted = verdict?.refuted ?? []
}
log(`Review: ${found.length} found, ${confirmed.length} confirmed, ${refactors.length} refactors suggested`)

phase('Fix')
const fixed = await agent(`Edit the change in one pass, then rerun once the builds, tests, benchmarks, and checks defined in AGENTS.md for every package or directory you touched.
${scope}
1. Fix each confirmed finding: the smallest correct fix at its root cause.
${JSON.stringify(confirmed, null, 2)}
2. Apply the refactor suggestions worth their diff; skip the rest with one line why each.
${JSON.stringify(refactors, null, 2)}
3. Clean up the change's own lines (docs/contributing/clean-code.md): dead code, duplication, unclear names, comments that restate the code or no longer match it, unused imports, places an existing helper should be reused. Keep behavior identical and preserve other agents' edits.`,
  { label: 'fix', phase: 'Fix', schema: FIXED })

const walk = (flows, round) => agent(`End-to-end verify a code change (${e2e} mode).
${scope}
${flows}
Walk each changed flow once using the verification commands and environments documented in AGENTS.md for the touched surfaces (builds, targeted suites, local smoke checks of changed endpoints/services, applicable integration or UI E2E tests, and artifact validation).
- For UI changes, capture matching before-and-after screenshots for every affected UI surface (recreate the before state from an unmodified baseline when missing) and include their paths in detail.
- Edit an existing test only when it matches behavior this change intentionally alters and record why; otherwise report a failing test as fail.
- Report unavailable external dependencies/services/tools honestly as not_run with the reason; classify a failure as preexisting only with evidence it fails without this change.
- Track every temporary process you start and stop only task-owned processes when done.
- For docs/config-only changes with no runtime behavior, validate affected artifacts and return one not_run check stating why.`,
  { label: `e2e:${round}`, phase: 'E2E', schema: CHECKS })

phase('E2E')
const first = await walk('Walk the flows the change touches.', 1)
let checks = first?.checks ?? []
const failures = checks.filter((c) => c.result === 'fail')
let e2eFix = null
if (failures.length) {
  e2eFix = await agent(`Fix these E2E failures in the change (smallest correct root-cause fix), then rerun the builds and tests the fix touches.
${scope}
${JSON.stringify(failures, null, 2)}`, { label: 'fix:e2e', phase: 'E2E', schema: FIXED })
  if (e2eFix?.applied.length) {
    const again = await walk(`This is the second walk, after fixes for these failures of the first. Walk only these flows:\n${JSON.stringify(failures.map((f) => `${f.surface}: ${f.flow}`), null, 2)}`, 2)
    checks = [...checks.filter((c) => c.result !== 'fail'), ...(again?.checks ?? failures)]
  }
}

return {
  review: { found: found.length, confirmed, refuted },
  fix: { refactors, ...fixed },
  e2e: { checks, fix: e2eFix },
  next: 'Summarize Review (confirmed + disposition, refuted + why), Fix (applied/skipped + exact checks/tests/benchmarks), E2E (each surface/flow/result/evidence and not_run reasons), UI evidence (if UI changed), and readiness to commit. Do not auto-commit or push unless explicitly authorized; confirm all task-owned temporary processes were stopped.',
}
