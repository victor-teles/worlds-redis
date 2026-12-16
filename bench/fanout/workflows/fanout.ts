// Workflows for the end-to-end A/B in `bench/workflows.bench-test.ts`
// (`BENCH_FANOUT_SERVER=1`). `addition` and `threeBatchesOfFiveWorkflow`
// match `@workflow/world-testing`'s; all of them are built into one bundle so
// every workload runs on the same server.

async function add(a: number, b: number): Promise<number> {
  'use step';
  return a + b;
}

/** No step: the run starts and completes in one delivery. */
export async function noStepWorkflow(): Promise<number> {
  'use workflow';
  return 1;
}

/** One step. */
export async function addition(num: number, num2: number): Promise<number> {
  'use workflow';
  return add(num, num2);
}

/** Ten sequential steps, each waiting on the one before. */
export async function tenSequentialWorkflow(): Promise<number> {
  'use workflow';
  let total = 0;
  for (let i = 0; i < 10; i++) total = await add(total, i);
  return total;
}

/** Three sequential fan-outs of five steps. */
export async function threeBatchesOfFiveWorkflow(): Promise<number[]> {
  'use workflow';
  const results: number[] = [];
  for (const base of [1, 2, 3]) {
    results.push(
      ...(await Promise.all([10, 20, 30, 40, 50].map((n) => add(base, n))))
    );
  }
  return results;
}

/** One fan-out of 64 steps. */
export async function wideFanOutWorkflow(): Promise<number> {
  'use workflow';
  const results = await Promise.all(
    Array.from({ length: 64 }, (_, i) => add(i, 1))
  );
  return results.reduce((sum, n) => sum + n, 0);
}
