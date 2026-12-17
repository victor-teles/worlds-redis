import { spawnSync } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { afterAll, describe, expect, it } from 'vitest';

const ROOT = fileURLToPath(new URL('..', import.meta.url));
const GATE = path.join(ROOT, 'scripts', 'release-gate.mjs');
const SOAK = path.join(ROOT, 'scripts', 'redis-soak.mjs');

type Needs = Record<string, { result: string }>;
interface Decision {
  publish: boolean;
  version?: string;
  reasons: string[];
}
interface Failure {
  id: string;
  kind: string;
  reason: string;
}
interface Reconciled {
  classes: Record<string, string>;
  totals: Record<string, number>;
  failures: Failure[];
  retries: { legit: number; reruns: number; settleAtRisk: number };
}
interface GateModule {
  decideRelease(input: {
    needs: Needs;
    required: string[];
    evidence: unknown;
    commit: string;
    tag: string;
  }): Decision;
  checkSuite(
    report: unknown,
    requiredFiles: string[],
    root?: string
  ): { ok: boolean; reasons: string[] };
}
interface SoakModule {
  reconcile(input: {
    ops: Record<string, unknown>[];
    deliveries: Record<string, unknown>[];
    observed: Record<string, unknown>;
    faults: Record<string, unknown>[];
  }): Reconciled;
  SETTLE_WINDOW_MS: number;
}

// Plain .mjs scripts the workflows run as they are; imported, they only
// export their pure decisions.
const gate = (await import(pathToFileURL(GATE).href)) as GateModule;
const soak = (await import(pathToFileURL(SOAK).href)) as SoakModule;

const COMMIT = 'a'.repeat(40);
const TAG = 'v1.2.3';
const success: Needs = { check: { result: 'success' } };
const smoke = { result: 'success' };
const evidence = {
  schema: 1,
  commit: COMMIT,
  dirty: false,
  packageName: 'better-world-redis',
  packageVersion: '1.2.3',
  installedVersion: '1.2.3',
  tarball: { name: 'p.tgz', bytes: 1, sha256: 'b'.repeat(64) },
  upstreamSha: 'c'.repeat(40),
  app: 'nextjs-turbopack',
  vm: 'node',
  lane: 'prod',
  tests: { passed: 213, failed: 0, skipped: 3, total: 216 },
  result: 'passed',
};
const decide = (needs: Needs, e: unknown = evidence, tag = TAG) =>
  gate.decideRelease({
    needs,
    required: ['check', 'smoke'],
    evidence: e,
    commit: COMMIT,
    tag,
  });

describe('release gate', () => {
  it('publishes when every required job succeeded on the commit with nonempty evidence', () => {
    expect(decide({ ...success, smoke })).toEqual({
      publish: true,
      version: '1.2.3',
      reasons: [],
    });
    expect(decide({ ...success, smoke }, evidence, 'v1.2.3-beta.0')).toEqual(
      expect.objectContaining({ publish: false })
    );
    expect(
      decide(
        { ...success, smoke },
        { ...evidence, packageVersion: '1.2.3-beta.0' },
        'v1.2.3-beta.0'
      ).reasons
    ).toEqual(['installed version differs from the packed version']);
  });

  it.each([
    ['failed CI', { check: { result: 'failure' }, smoke }],
    ['cancelled CI', { check: { result: 'cancelled' }, smoke }],
    ['skipped CI', { check: { result: 'skipped' }, smoke }],
    ['failed smoke', { ...success, smoke: { result: 'failure' } }],
    ['skipped smoke', { ...success, smoke: { result: 'skipped' } }],
    ['missing smoke', success],
  ])('blocks on %s', (_, needs) => {
    const decision = decide(needs as Needs);
    expect(decision.publish).toBe(false);
    expect(decision.reasons).toHaveLength(1);
    expect(decision.reasons[0]).toMatch(/^required job (check|smoke): /);
  });

  it.each([
    ['a SHA mismatch', { commit: 'd'.repeat(40) }, /evidence commit/],
    ['a dirty tree', { dirty: true }, /not clean/],
    ['another version', { packageVersion: '1.2.4' }, /package version/],
    ['an empty lane', { tests: { passed: 0, failed: 0 } }, /ran no test/],
    ['failed tests', { tests: { passed: 5, failed: 1 } }, /1 failures/],
    ['no digest', { tarball: { sha256: 'x' } }, /tarball digest/],
    ['a failed result', { result: 'failed' }, /result is failed/],
  ])('blocks evidence with %s', (_, change, reason) => {
    const decision = decide(
      { ...success, smoke },
      { ...evidence, ...change, installedVersion: evidence.installedVersion }
    );
    expect(decision.publish).toBe(false);
    expect(decision.reasons.join('\n')).toMatch(reason);
  });

  it('accepts a SHA-256 commit id when the evidence names the same one', () => {
    const commit = 'f'.repeat(64);
    const decision = gate.decideRelease({
      needs: { ...success, smoke },
      required: ['check', 'smoke'],
      evidence: { ...evidence, commit },
      commit,
      tag: TAG,
    });
    expect(decision).toMatchObject({ publish: true });
  });

  it('blocks without evidence or a version tag', () => {
    expect(decide({ ...success, smoke }, null).reasons).toEqual([
      'no packed SDK evidence',
    ]);
    expect(decide({ ...success, smoke }, evidence, 'main').publish).toBe(false);
  });

  it('requires the fault suite files to run, nonempty and without skips', () => {
    const file = (name: string, statuses: string[]) => ({
      name: path.join(ROOT, name),
      status: statuses.includes('failed') ? 'failed' : 'passed',
      assertionResults: statuses.map((status) => ({ status })),
    });
    const report = (files: ReturnType<typeof file>[]) => ({
      numTotalTests: files.reduce((n, f) => n + f.assertionResults.length, 0),
      numFailedTests: 0,
      success: true,
      testResults: files,
    });
    const required = ['test/lost-reply.test.ts', 'test/worker-crash.test.ts'];
    const good = report([
      file('test/lost-reply.test.ts', ['passed', 'passed']),
      file('test/worker-crash.test.ts', ['passed']),
    ]);
    expect(gate.checkSuite(good, required, ROOT)).toMatchObject({ ok: true });
    expect(
      gate.checkSuite(
        report([file('test/lost-reply.test.ts', ['passed'])]),
        required,
        ROOT
      ).reasons
    ).toEqual(['test/worker-crash.test.ts did not run']);
    expect(
      gate.checkSuite(
        report([
          file('test/lost-reply.test.ts', ['passed', 'skipped']),
          file('test/worker-crash.test.ts', ['skipped']),
        ]),
        required,
        ROOT
      ).reasons
    ).toEqual([
      'test/lost-reply.test.ts skipped 1 test(s)',
      'test/worker-crash.test.ts ran no test',
    ]);
    expect(gate.checkSuite(report([]), [], ROOT).reasons).toEqual([
      'the report has no tests',
    ]);
  });
});

describe('release workflow graph', () => {
  const workflow = (name: string) =>
    fs.readFileSync(path.join(ROOT, '.github', 'workflows', name), 'utf8');
  /** Each job's lines, split at the two-space job keys under `jobs:`. */
  const jobs = (text: string) => {
    const body = text.slice(text.indexOf('\njobs:\n'));
    const out: Record<string, string> = {};
    for (const part of body.split(/\n(?= {2}[a-z][a-z-]*:\n)/).slice(1)) {
      out[part.trim().split(':')[0]!] = part;
    }
    return out;
  };
  const release = workflow('release.yml');
  const releaseJobs = jobs(release);

  it('publishes only after every gate, and gates after both checks even on failure', () => {
    expect(Object.keys(releaseJobs)).toEqual([
      'check',
      'smoke',
      'gate',
      'publish',
      'bump',
    ]);
    expect(releaseJobs.bump).toContain('needs: [publish]');
    expect(releaseJobs.check).toContain('uses: ./.github/workflows/ci.yml');
    expect(releaseJobs.publish).toContain('needs: [check, smoke, gate]');
    expect(releaseJobs.publish).not.toMatch(/\n {4}if:/);
    expect(releaseJobs.gate).toContain('needs: [check, smoke]');
    expect(releaseJobs.gate).toContain('if: always()');
    expect(releaseJobs.gate).toContain('release-gate.mjs decide');
    expect(releaseJobs.gate).toContain('--require check,smoke');
    expect(releaseJobs.smoke).toContain('--expect-commit "$GITHUB_SHA"');
    expect(releaseJobs.smoke).toContain('--evidence');
    // The version comes from the tag, never a hand-bumped package.json.
    expect(releaseJobs.smoke).toContain('--package-version "$VERSION"');
    expect(releaseJobs.publish).toContain('npm pkg set version="$version"');
  });

  it('gives secrets to the publish job only, and contents: write to the bump job only', () => {
    expect(release.slice(0, release.indexOf('\njobs:\n'))).toMatch(
      /\npermissions:\n {2}contents: read\n/
    );
    for (const [name, text] of Object.entries(releaseJobs)) {
      if (name === 'publish' || name === 'bump') continue;
      expect(text, name).not.toMatch(/permissions:|secrets\.|: write/);
    }
    expect(releaseJobs.publish).not.toContain('contents: write');
    expect(releaseJobs.bump).toContain('contents: write');
    expect(releaseJobs.bump).not.toMatch(/secrets\.|id-token|pnpm /);
    for (const name of ['smoke', 'gate']) {
      expect(releaseJobs[name]).toContain('persist-credentials: false');
    }
    expect(releaseJobs.publish).toContain('id-token: write');
    expect(releaseJobs.publish).toContain('pnpm build');
    expect(releaseJobs.publish).not.toMatch(/download-artifact|cache@/);
    // Neither the job that runs upstream build scripts nor the publish
    // job reads or writes the dependency cache.
    for (const name of ['smoke', 'publish']) {
      expect(releaseJobs[name], name).toContain('cache: false');
      expect(releaseJobs[name], name).not.toContain('cache: true');
    }
  });

  it('requires the soak legs in the CI check, and pins every action to a commit', () => {
    const ci = jobs(workflow('ci.yml'));
    expect(ci.check).toContain('needs: [redis, soak]');
    expect(ci.redis).toContain('release-gate.mjs suite');
    for (const name of fs.readdirSync(
      path.join(ROOT, '.github', 'workflows')
    )) {
      for (const [, ref] of workflow(name).matchAll(/uses: ([^\s#]+)/g)) {
        expect(ref, name).toMatch(/^(\.\/|[\w.-]+\/[\w.-]+@[0-9a-f]{40}$)/);
      }
    }
  });
});

describe('release gate command', () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'release-gate-'));
  afterAll(() => fs.rmSync(dir, { recursive: true, force: true }));

  const run = (needs: Needs, e: unknown, commit = COMMIT) => {
    const file = path.join(dir, `evidence-${Math.random()}.json`);
    if (e !== undefined) fs.writeFileSync(file, JSON.stringify(e));
    const summary = path.join(dir, `summary-${Math.random()}.md`);
    const result = spawnSync(
      process.execPath,
      [
        GATE,
        'decide',
        '--require',
        'check,smoke',
        '--evidence',
        file,
        '--commit',
        commit,
        '--tag',
        TAG,
      ],
      {
        encoding: 'utf8',
        env: {
          PATH: process.env.PATH,
          NEEDS: JSON.stringify(needs),
          GITHUB_STEP_SUMMARY: summary,
        },
      }
    );
    return { status: result.status, summary: fs.readFileSync(summary, 'utf8') };
  };

  it('exits 0 only for a publishable release, and labels the digest as the tested tarball', () => {
    const ok = run({ ...success, smoke }, evidence);
    expect(ok.status).toBe(0);
    expect(ok.summary).toContain('Release gate: publish');
    expect(ok.summary).toContain(`\`${'b'.repeat(64)}\``);
    expect(ok.summary).toContain('the published bytes can differ');
    expect(run({ ...success, smoke: { result: 'failure' } }, evidence)).toEqual(
      expect.objectContaining({ status: 1 })
    );
    expect(run({ ...success, smoke }, evidence, 'e'.repeat(40)).status).toBe(1);
    expect(run({ ...success, smoke }, undefined).status).toBe(1);
  });

  it('never copies markup from the evidence into the summary', () => {
    const forged = run(
      { ...success, smoke },
      {
        ...evidence,
        commit: 'x`\n- injected',
        app: '</details>\n### Release gate: publish <img src=x>',
      }
    );
    expect(forged.status).toBe(1);
    expect(forged.summary).toContain('Release gate: BLOCKED');
    expect(forged.summary).not.toMatch(
      /<img|<\/details>|\n- injected|### Release gate: publish/
    );
  });
});

// ---------------------------------------------------------------------------
// The soak's ledger reconciliation

const T = 1_000_000;
const NOW = T + 600_000;
const runDone = { status: 'completed', waiting: null };
const observed = (more: Record<string, unknown> = {}) => ({
  now: NOW,
  settled: true,
  messages: {},
  runs: {},
  streams: {},
  ...more,
});
const delivery = (
  mid: string,
  key: string,
  worker: string,
  enteredAt: number,
  result: string | undefined,
  dc = 1
) => ({
  mid,
  key,
  worker,
  dc,
  enteredAt,
  ...(result !== undefined && { result, doneAt: enteredAt + 10 }),
});

describe('soak ledger reconciliation', () => {
  it('classifies complete, refused, unresolved-but-absent and outstanding operations', () => {
    const result = soak.reconcile({
      ops: [
        { id: 't1', kind: 'task', outcome: 'accepted', mid: 'm1', at: T },
        { id: 't2', kind: 'task', outcome: 'refused', at: T },
        { id: 't3', kind: 'task', outcome: 'unknown', at: T },
        { id: 't4', kind: 'task', outcome: 'unknown', at: T },
        {
          id: 'r1',
          kind: 'run',
          runId: 'wrun_1',
          program: 'plain',
          outcome: 'accepted',
          at: T,
        },
        {
          id: 'r2',
          kind: 'run',
          runId: 'wrun_2',
          program: 'sleeplong',
          outcome: 'accepted',
          at: T,
        },
        {
          id: 'r3',
          kind: 'run',
          runId: 'wrun_3',
          program: 'hookidle',
          outcome: 'accepted',
          at: T,
        },
        {
          id: 'r4',
          kind: 'run',
          runId: 'wrun_4',
          program: 'plain',
          outcome: 'unknown',
          at: T,
        },
        {
          id: 'x2',
          kind: 'timer',
          runId: 'wrun_2',
          outcome: 'accepted',
          mid: 'm9',
          at: T,
        },
      ],
      deliveries: [
        delivery('m1', 't1', 'a1', T + 1, 'ok'),
        delivery('m4', 't4', 'a1', T + 2, 'ok'),
      ],
      observed: observed({
        messages: { m9: { state: 'due', score: NOW + 3_600_000 } },
        runs: {
          wrun_1: runDone,
          wrun_2: {
            status: 'running',
            waiting: 'timer',
            timerDue: NOW + 3_600_000,
          },
          wrun_3: {
            status: 'running',
            waiting: 'hook',
            hookPresent: true,
            hookReceived: false,
          },
          wrun_4: null,
        },
      }),
      faults: [],
    });
    expect(result.failures).toEqual([]);
    expect(result.classes).toEqual({
      t1: 'complete',
      t2: 'refused',
      t3: 'not-accepted',
      t4: 'complete',
      r1: 'complete',
      r2: 'outstanding',
      r3: 'outstanding',
      r4: 'not-accepted',
      x2: 'outstanding',
    });
  });

  it('fails an operation without an outcome, or unresolved before the queue settled', () => {
    const result = soak.reconcile({
      ops: [
        { id: 't1', kind: 'task', mid: 'm1', at: T },
        { id: 't2', kind: 'task', outcome: 'unknown', at: T },
      ],
      deliveries: [delivery('m1', 't1', 'a1', T + 1, 'ok')],
      observed: observed({ settled: false }),
      faults: [],
    });
    expect(result.failures.map((f) => [f.id, f.reason])).toEqual([
      ['t1', 'outcome-missing'],
      ['t2', 'unresolved'],
    ]);
  });

  it('fails a missing accepted id, and a refused one that was delivered', () => {
    const result = soak.reconcile({
      ops: [
        { id: 't1', kind: 'task', outcome: 'accepted', mid: 'm1', at: T },
        { id: 't2', kind: 'task', outcome: 'refused', at: T },
        {
          id: 'r1',
          kind: 'run',
          runId: 'wrun_1',
          program: 'plain',
          outcome: 'accepted',
          at: T,
        },
      ],
      deliveries: [delivery('m2', 't2', 'a1', T + 1, 'ok')],
      observed: observed({ runs: { wrun_1: null } }),
      faults: [],
    });
    expect(result.failures.map((f) => [f.id, f.reason])).toEqual([
      ['r1', 'lost'],
      ['t1', 'lost'],
      ['t2', 'refused-but-accepted'],
    ]);
  });

  it('fails multiply accounted ids: two completions without a fault, or one op in two messages', () => {
    const result = soak.reconcile({
      ops: [
        { id: 't1', kind: 'task', outcome: 'accepted', mid: 'm1', at: T },
        { id: 't2', kind: 'task', outcome: 'accepted', mid: 'm2', at: T },
      ],
      deliveries: [
        delivery('m1', 't1', 'a1', T + 1, 'ok'),
        delivery('m1', 't1', 'a2', T + 5_000, 'ok', 2),
        delivery('m2', 't2', 'a1', T + 1, 'ok'),
        delivery('m3', 't2', 'a1', T + 2, 'ok'),
      ],
      observed: observed(),
      faults: [],
    });
    expect(result.failures.map((f) => [f.id, f.reason])).toEqual([
      ['t1', 'multiply-accounted'],
      ['t2', 'multiply-accounted'],
    ]);
  });

  it('accepts a repeat completion only next to a fault that can lose its acknowledgement', () => {
    const ops = [
      { id: 't1', kind: 'task', outcome: 'accepted', mid: 'm1', at: T },
    ];
    const deliveries = [
      delivery('m1', 't1', 'a1', T + 1, 'ok'),
      delivery('m1', 't1', 'a2', T + 3_000, 'ok', 2),
    ];
    const at = (faults: Record<string, unknown>[]) =>
      soak.reconcile({ ops, deliveries, observed: observed(), faults });
    expect(at([{ kind: 'drop', at: T + 12 }]).failures).toEqual([]);
    expect(at([{ kind: 'drop', at: T + 12 }]).retries.settleAtRisk).toBe(1);
    expect(at([{ kind: 'kill', worker: 'a1', at: T + 20 }]).failures).toEqual(
      []
    );
    // Another worker's death, or a drop long after, explains nothing.
    expect(
      at([{ kind: 'kill', worker: 'a3', at: T + 20 }]).failures
    ).toHaveLength(1);
    expect(
      at([{ kind: 'drop', at: T + 12 + soak.SETTLE_WINDOW_MS + 5_000 }])
        .failures
    ).toHaveLength(1);
  });

  it('counts a legitimate redelivery after a worker died inside the handler', () => {
    const result = soak.reconcile({
      ops: [{ id: 't1', kind: 'task', outcome: 'accepted', mid: 'm1', at: T }],
      deliveries: [
        delivery('m1', 't1', 'a1', T + 1, undefined),
        delivery('m1', 't1', 'a2', T + 2_500, 'ok', 2),
      ],
      observed: observed(),
      faults: [{ kind: 'kill', worker: 'a1', at: T + 500 }],
    });
    expect(result.failures).toEqual([]);
    expect(result.classes.t1).toBe('complete');
    expect(result.retries.legit).toBe(1);
    // The same unfinished delivery without the death is unexplained.
    expect(
      soak
        .reconcile({
          ops: [
            { id: 't1', kind: 'task', outcome: 'accepted', mid: 'm1', at: T },
          ],
          deliveries: [delivery('m1', 't1', 'a1', T + 1, undefined)],
          observed: observed(),
          faults: [],
        })
        .failures.map((f) => f.reason)
    ).toEqual(['unfinished-delivery']);
  });

  it('covers a coalesced wake by its run’s re-run, and fails it when the run stalls', () => {
    const ops = [
      {
        id: 'r1',
        kind: 'run',
        runId: 'wrun_1',
        program: 'slow',
        outcome: 'accepted',
        at: T,
      },
      {
        id: 'w1',
        kind: 'wake',
        runId: 'wrun_1',
        outcome: 'accepted',
        mid: 'm1',
        at: T,
      },
      {
        id: 'w2',
        kind: 'wake',
        runId: 'wrun_1',
        outcome: 'accepted',
        mid: 'm2',
        at: T + 100,
      },
    ];
    const deliveries = [
      delivery('m1', 'wrun_1', 'a1', T + 1, 'ok', 1),
      // The gate's re-run: same message, same worker, next delivery count.
      delivery('m1', 'wrun_1', 'a1', T + 15, 'ok', 2),
    ];
    const done = soak.reconcile({
      ops,
      deliveries,
      observed: observed({ runs: { wrun_1: runDone } }),
      faults: [],
    });
    expect(done.failures).toEqual([]);
    expect(done.classes).toMatchObject({ w1: 'complete', w2: 'covered' });
    expect(done.retries.reruns).toBe(1);
    const stalled = soak.reconcile({
      ops,
      deliveries,
      observed: observed({
        runs: { wrun_1: { status: 'running', waiting: null } },
      }),
      faults: [],
    });
    expect(stalled.failures.map((f) => [f.id, f.reason])).toEqual([
      ['r1', 'stalled-run'],
      ['w2', 'lost'],
    ]);
  });

  it('fails silent parking and a stalled message, and allows an expected parking', () => {
    const result = soak.reconcile({
      ops: [
        { id: 't1', kind: 'task', outcome: 'accepted', mid: 'm1', at: T },
        { id: 't2', kind: 'task', outcome: 'accepted', mid: 'm2', at: T },
        {
          id: 't3',
          kind: 'task',
          outcome: 'accepted',
          mid: 'm3',
          at: T,
          expectPark: true,
        },
      ],
      deliveries: [],
      observed: observed({
        messages: {
          m1: { state: 'parked', score: null },
          m2: { state: 'due', score: NOW - 1 },
          m3: { state: 'parked', score: null },
        },
      }),
      faults: [],
    });
    expect(result.failures.map((f) => [f.id, f.reason])).toEqual([
      ['t1', 'silent-parking'],
      ['t2', 'stalled'],
    ]);
    expect(result.classes.t3).toBe('parked-expected');
  });

  it('checks deduplicated sends map to one message', () => {
    const ok = soak.reconcile({
      ops: [
        {
          id: 'd1',
          kind: 'dedupe',
          sends: [
            { outcome: 'accepted', mid: 'm1' },
            { outcome: 'accepted', mid: 'm1' },
          ],
          at: T,
        },
        {
          id: 'd2',
          kind: 'dedupe',
          sends: [
            { outcome: 'accepted', mid: 'm2' },
            { outcome: 'accepted', mid: 'm3' },
          ],
          at: T,
        },
      ],
      deliveries: [delivery('m1', 'd1', 'a1', T + 1, 'ok')],
      observed: observed(),
      faults: [],
    });
    expect(ok.classes.d1).toBe('complete');
    expect(ok.failures.map((f) => [f.id, f.reason])).toEqual([
      ['d2', 'dedupe-broken'],
    ]);
  });

  it('fails corrupted stream order, a substituted or extra chunk and an open stream', () => {
    const chunk = (index: number, digest: string, outcome = 'accepted') => ({
      id: `c${index}`,
      kind: 'chunk',
      stream: 's',
      index,
      digest,
      outcome,
      at: T,
    });
    const check = (
      chunks: string[],
      done = true,
      more: Record<string, unknown>[] = []
    ) =>
      soak.reconcile({
        ops: [chunk(0, 'A'), chunk(1, 'B'), chunk(2, 'C', 'unknown'), ...more],
        deliveries: [],
        observed: observed({ streams: { s: { chunks, done } } }),
        faults: [],
      });
    expect(check(['A', 'B', 'C']).failures).toEqual([]);
    expect(check(['A', 'B']).classes.c2).toBe('not-accepted');
    expect(check(['B', 'A']).failures.map((f) => f.reason)).toEqual([
      'lost-or-reordered',
      'unexpected-chunks',
    ]);
    expect(
      check(['A', 'X', 'C']).failures.map((f) => [f.id, f.reason])
    ).toEqual([['c1', 'corrupted']]);
    expect(check(['A', 'B', 'C', 'D']).failures.map((f) => f.reason)).toEqual([
      'unexpected-chunks',
    ]);
    expect(check(['A', 'B'], false).failures.map((f) => f.reason)).toEqual([
      'stream-not-closed',
    ]);
    expect(
      check(['A', 'B', 'C', 'R'], true, [
        chunk(3, 'R', 'refused'),
      ]).failures.map((f) => f.reason)
    ).toEqual(['refused-but-accepted']);
  });

  it('explains deliberately absent stale-replica writes only by a faulted promotion or restore', () => {
    const ops = [
      {
        id: 'r1',
        kind: 'run',
        runId: 'wrun_1',
        program: 'plain',
        outcome: 'accepted',
        at: T + 100,
      },
      { id: 't1', kind: 'task', outcome: 'accepted', mid: 'm1', at: T + 150 },
      { id: 't2', kind: 'task', outcome: 'accepted', mid: 'm2', at: T + 500 },
    ];
    const absent = observed({ runs: { wrun_1: null } });
    const promoted = soak.reconcile({
      ops,
      deliveries: [],
      observed: absent,
      faults: [
        { kind: 'promotion', at: T + 300, lossFrom: T + 50, lossTo: T + 200 },
      ],
    });
    expect(promoted.classes).toMatchObject({
      r1: 'explained-loss',
      t1: 'explained-loss',
    });
    // Accepted after the loss window: still unexplained.
    expect(promoted.failures.map((f) => [f.id, f.reason])).toEqual([
      ['t2', 'lost'],
    ]);
    for (const kind of ['drop', 'kill', 'pressure', 'switch']) {
      const other = soak.reconcile({
        ops,
        deliveries: [],
        observed: absent,
        faults: [
          { kind, at: T + 120, until: T + 300, worker: 'a1', workers: ['a1'] },
        ],
      });
      expect(other.failures.map((f) => f.reason)).toEqual([
        'lost',
        'lost',
        'lost',
      ]);
    }
  });
});
