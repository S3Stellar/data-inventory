/** End-to-end tests: start PostgreSQL and Kafka with Testcontainers (Docker required). */
module.exports = {
  testEnvironment: 'node',
  roots: ['<rootDir>/test/e2e'],
  testRegex: String.raw`\.e2e-spec\.ts$`,
  transform: { [String.raw`^.+\.ts$`]: ['ts-jest', { tsconfig: 'tsconfig.json' }] },
  moduleFileExtensions: ['ts', 'js', 'json'],
  testTimeout: 240000,
};
