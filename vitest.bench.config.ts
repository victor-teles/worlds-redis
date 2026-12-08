import { defineConfig } from 'vitest/config';

/** `pnpm bench`: end-to-end throughput, not part of `pnpm test`. */
export default defineConfig({
  test: {
    include: ['bench/**/*.bench-test.ts'],
    globalSetup: ['test/global-setup.ts'],
    setupFiles: ['test/setup.ts'],
    fileParallelism: false,
    testTimeout: 60 * 60_000,
    hookTimeout: 120_000,
  },
});
