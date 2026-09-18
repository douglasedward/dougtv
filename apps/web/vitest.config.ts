import { defineConfig } from 'vitest/config';

export default defineConfig({
  test: {
    // The player itself needs a browser; the arithmetic it publishes
    // does not. Only the latter is tested here.
    include: ['src/lib/**/*.test.ts'],
    environment: 'node',
  },
});
