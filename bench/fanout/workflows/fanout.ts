// Workflows for the fan-out comparison in `bench/workflows.bench-test.ts`
// (`BENCH_FANOUT_SERVER=1`). The first two match `@workflow/world-testing`'s
// `addition` and `threeBatchesOfFiveWorkflow`; all three are built into one
// bundle so every workload runs on the same server.

async function add(a: number, b: number): Promise<number> {
  'use step';
  return a + b;
}

/** One step. */
export async function addition(num: number, num2: number): Promise<number> {
  'use workflow';
  return add(num, num2);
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
