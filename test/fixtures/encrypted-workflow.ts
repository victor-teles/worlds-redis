// A Workflow SDK client process for `test/encryption.test.ts`: it runs
// `workflow/api` against the built World (`WORKFLOW_TARGET_WORLD`), with the
// encryption settings of its own environment, and never consumes the queue.
// The workflows are the prebuilt ones of `@workflow/world-testing`, which the
// test's server processes execute.
//
//   node test/fixtures/encrypted-workflow.ts <command> '<json>'
//
// Commands: `start` ({ file, workflow, args, retention? }) → { runId };
// `result` ({ runId }) → { value }; `read` ({ runId, idleMs? }) → { text };
// `resume` ({ token, payload }) → { runId }. Prints one JSON line: the answer
// with `ok: true`, or `ok: false` and the error's name, code and message.
import { createRequire } from 'node:module';
import { getRun, resumeHook, start } from 'workflow/api';
import { getWorld } from 'workflow/runtime';

process.env.WORKFLOW_REDIS_SKIP_WORKERS = '1';

const require = createRequire(import.meta.url);
const manifest =
  require('@workflow/world-testing/dist/.well-known/workflow/v1/manifest.json') as {
    workflows: Record<string, Record<string, { workflowId: string }>>;
  };

const [command, raw] = process.argv.slice(2);
const input = JSON.parse(raw ?? '{}');

const within = <T>(promise: Promise<T>, ms: number): Promise<T> =>
  Promise.race([
    promise,
    new Promise<never>((_, reject) =>
      setTimeout(() => reject(new Error(`Timed out after ${ms} ms`)), ms)
    ),
  ]);

async function run(): Promise<Record<string, unknown>> {
  switch (command) {
    case 'start': {
      const workflow = manifest.workflows[input.file]?.[input.workflow];
      if (!workflow) throw new Error('Unknown workflow');
      const handle = await start(workflow, input.args ?? [], {
        ...(input.retention === 0 && { experimental_retention: 0 }),
      });
      return { runId: handle.runId };
    }
    case 'result': {
      const value = await within(getRun(input.runId).returnValue, 20_000);
      return { value };
    }
    case 'read': {
      // The workflows' default stream stays open after the run; read what
      // arrives until it is idle for `idleMs`.
      const reader = getRun(input.runId).getReadable().getReader();
      const chunks: string[] = [];
      const decoder = new TextDecoder();
      for (;;) {
        const next = await Promise.race([
          reader.read(),
          new Promise<null>((r) => setTimeout(r, input.idleMs ?? 2_000, null)),
        ]);
        if (next === null || next.done) break;
        const { value } = next;
        chunks.push(
          value instanceof Uint8Array ? decoder.decode(value) : String(value)
        );
      }
      reader.cancel().catch(() => {});
      return { text: chunks.join('') };
    }
    case 'resume': {
      const resumed = await resumeHook(input.token, input.payload);
      return { runId: resumed.runId };
    }
    default:
      throw new Error('Unknown command');
  }
}

let line: Record<string, unknown>;
try {
  line = { ok: true, ...(await run()) };
} catch (error) {
  const e = error as { name?: string; code?: unknown; message?: string };
  line = {
    ok: false,
    error: { name: e?.name, code: e?.code, message: String(e?.message) },
  };
}
process.stdout.write(`${JSON.stringify(line)}\n`);
const world = (await getWorld()) as { close?: () => Promise<void> };
await within(world.close?.() ?? Promise.resolve(), 5_000).catch(() => {});
process.exit(0);
