module.exports = {
  preset: 'ts-jest',
  testEnvironment: 'node',
  rootDir: '.',
  testRegex: '.*\\.int-spec\\.ts$',
  // Resolves DOCKER_HOST before any container starts. See the file.
  globalSetup: '<rootDir>/test/support/docker-host.ts',
  moduleNameMapper: { '^@/(.*)$': '<rootDir>/src/$1' },
  // Pulling and starting a Postgres image is slow on a cold cache.
  testTimeout: 120_000,
};
