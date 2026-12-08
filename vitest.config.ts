import { defineConfig } from 'vitest/config';

export default defineConfig({
  test: {
    include: ['test/**/*.test.ts'],
    globalSetup: ['test/global-setup.ts'],
    setupFiles: ['test/setup.ts'],
    testTimeout: 30_000,
    hookTimeout: 120_000,
    // The upstream conformance suites ship from npm and import `vitest`
    // themselves: inline them so they share this run's vitest instance.
    server: {
      deps: {
        inline: [/@workflow\/world\/dist\/test-support/],
      },
    },
  },
});
