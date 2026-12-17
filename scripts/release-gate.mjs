#!/usr/bin/env node
/**
 * Release gate decisions, shared by `.github/workflows/ci.yml`,
 * `.github/workflows/release.yml` and `test/release-gates.test.ts`. Plain
 * Node.js with no dependencies: it reads JSON and decides, nothing else.
 *
 *   node scripts/release-gate.mjs suite --report vitest.json \
 *     --require test/lost-reply.test.ts,test/worker-crash.test.ts
 *   node scripts/release-gate.mjs decide --require check,smoke \
 *     --evidence smoke/evidence.json --commit <sha> --tag v1.2.3
 *
 * `decide` also reads the jobs' results from `NEEDS` (`toJSON(needs)` in a
 * workflow). It exits 0 only when publishing may go ahead, and appends a
 * summary to `GITHUB_STEP_SUMMARY` when that is set.
 */
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { parseArgs } from 'node:util';

/** A commit id: SHA-1, or SHA-256 in a repository that uses it. */
const SHA = /^(?:[0-9a-f]{40}|[0-9a-f]{64})$/;
const SHA256 = /^[0-9a-f]{64}$/;

/**
 * Whether a vitest JSON report shows the required files ran: each with at
 * least one passed test and none failed or skipped, and the whole run with
 * tests and no failure. A file that did not run at all, or ran empty, fails.
 */
export function checkSuite(report, requiredFiles, root = process.cwd()) {
  const reasons = [];
  const files = new Map();
  for (const suite of report?.testResults ?? []) {
    const name = path.relative(root, path.resolve(root, suite.name));
    const tests = suite.assertionResults ?? [];
    const count = (status) => tests.filter((t) => t.status === status).length;
    files.set(name.split(path.sep).join('/'), {
      passed: count('passed'),
      failed: count('failed') + (suite.status === 'failed' ? 1 : 0),
      skipped: tests.length - count('passed') - count('failed'),
    });
  }
  const total = report?.numTotalTests ?? 0;
  if (!report || total === 0) reasons.push('the report has no tests');
  if ((report?.numFailedTests ?? 0) > 0 || report?.success === false) {
    reasons.push('the run has failures');
  }
  for (const file of requiredFiles) {
    const counts = files.get(file);
    if (!counts) reasons.push(`${file} did not run`);
    else if (counts.passed === 0) reasons.push(`${file} ran no test`);
    else {
      if (counts.failed > 0) reasons.push(`${file} has failures`);
      if (counts.skipped > 0) {
        reasons.push(`${file} skipped ${counts.skipped} test(s)`);
      }
    }
  }
  return {
    ok: reasons.length === 0,
    reasons,
    total,
    files: Object.fromEntries(
      requiredFiles.map((file) => [file, files.get(file) ?? null])
    ),
  };
}

/**
 * Whether a release may publish.
 *
 * - `needs`: each job's `{ result }`, as `toJSON(needs)` gives it. Every
 *   `required` job must be present with `success`; `failure`, `cancelled`,
 *   `skipped` or a missing job blocks.
 * - `evidence`: what the packed SDK smoke recorded (`scripts/e2e-upstream.mjs
 *   --evidence`). It must name the exact `commit` with a clean tree, the
 *   tag's package version (also as installed from the tarball), a tarball
 *   digest, and a nonempty, failure-free test run.
 */
export function decideRelease({ needs, required, evidence, commit, tag }) {
  const reasons = [];
  for (const job of required) {
    const result = needs?.[job]?.result;
    if (result !== 'success') {
      reasons.push(`required job ${job}: ${result ?? 'missing'}`);
    }
  }
  if (!SHA.test(commit ?? '')) reasons.push('no release commit to check');
  const version = /^v(\d+\.\d+\.\d+(?:-[0-9A-Za-z.-]+)?)$/.exec(tag ?? '')?.[1];
  if (!version) reasons.push(`tag ${tag ?? '(none)'} is not a version tag`);

  if (!evidence || typeof evidence !== 'object') {
    reasons.push('no packed SDK evidence');
  } else {
    const e = evidence;
    if (e.commit !== commit) {
      reasons.push(`evidence commit ${e.commit ?? '(none)'} is not ${commit}`);
    }
    if (e.dirty !== false) reasons.push('evidence tree was not clean');
    if (e.packageVersion !== version) {
      reasons.push(
        `evidence package version ${e.packageVersion ?? '(none)'} is not ${version}`
      );
    }
    if (e.installedVersion !== e.packageVersion) {
      reasons.push('installed version differs from the packed version');
    }
    if (!SHA256.test(e.tarball?.sha256 ?? '')) {
      reasons.push('evidence has no tarball digest');
    }
    if (!SHA.test(e.upstreamSha ?? '')) {
      reasons.push('evidence has no upstream commit');
    }
    const t = e.tests ?? {};
    if (!(t.passed > 0)) reasons.push('the packed SDK lane ran no test');
    if (t.failed !== 0) {
      reasons.push(`the packed SDK lane has ${t.failed ?? 'unknown'} failures`);
    }
    if (e.result !== 'passed') {
      reasons.push(`evidence result is ${e.result ?? 'missing'}`);
    }
  }
  return { publish: reasons.length === 0, version, reasons };
}

function readJson(file) {
  try {
    return JSON.parse(fs.readFileSync(file, 'utf8'));
  } catch {
    return undefined;
  }
}

/**
 * Evidence text for the summary. The evidence comes from a job that ran
 * upstream build scripts: show plain characters only, never markup.
 */
function plain(value) {
  return String(value ?? '(none)')
    .replace(/[^\w.@/+:, ()-]/g, '?')
    .slice(0, 200);
}

function summary(lines) {
  const file = process.env.GITHUB_STEP_SUMMARY;
  if (file) fs.appendFileSync(file, `${lines.join('\n')}\n`);
}

function main(argv) {
  const [command, ...rest] = argv;
  const { values } = parseArgs({
    args: rest,
    options: {
      report: { type: 'string' },
      require: { type: 'string', default: '' },
      evidence: { type: 'string' },
      commit: { type: 'string' },
      tag: { type: 'string' },
    },
  });
  const required = values.require.split(',').filter(Boolean);
  if (command === 'suite') {
    const result = checkSuite(readJson(values.report), required);
    console.log(JSON.stringify(result, null, 2));
    summary([
      `### Required suite: ${result.ok ? 'passed' : 'BLOCKED'}`,
      '',
      `${result.total} tests in the report.`,
      ...Object.entries(result.files).map(
        ([file, c]) =>
          `- \`${file}\`: ${c ? `${c.passed} passed, ${c.failed} failed, ${c.skipped} skipped` : 'did not run'}`
      ),
      ...result.reasons.map((r) => `- **${r}**`),
    ]);
    return result.ok ? 0 : 1;
  }
  if (command === 'decide') {
    let needs;
    try {
      needs = JSON.parse(process.env.NEEDS ?? '{}');
    } catch {
      needs = {};
    }
    const evidence = values.evidence ? readJson(values.evidence) : undefined;
    const decision = decideRelease({
      needs,
      required,
      evidence,
      commit: values.commit,
      tag: values.tag,
    });
    console.log(JSON.stringify({ ...decision, evidence }, null, 2));
    summary([
      `### Release gate: ${decision.publish ? 'publish' : 'BLOCKED'}`,
      '',
      ...required.map((job) => `- \`${job}\`: ${plain(needs?.[job]?.result)}`),
      ...(evidence
        ? [
            `- Tested commit \`${plain(evidence.commit)}\`, package ${plain(evidence.packageVersion)}`,
            `- Tested tarball sha256 \`${plain(evidence.tarball?.sha256)}\`. This is the tarball the smoke job built and tested; the publish job rebuilds from the same commit, so the published bytes can differ.`,
            `- Upstream \`${plain(evidence.upstreamSha)}\`, ${plain(evidence.app)} / ${plain(evidence.vm)} / ${plain(evidence.lane)}: ${plain(evidence.tests?.passed)} passed, ${plain(evidence.tests?.failed)} failed, ${plain(evidence.tests?.skipped)} skipped`,
          ]
        : []),
      ...decision.reasons.map((r) => `- **${plain(r)}**`),
    ]);
    return decision.publish ? 0 : 1;
  }
  console.error('Usage: release-gate.mjs suite|decide [options]');
  return 2;
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  process.exitCode = main(process.argv.slice(2));
}
