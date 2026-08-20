/**
 * Reads a required environment variable, failing loudly at startup.
 *
 * A service that boots with a missing DATABASE_URL and only discovers it
 * on the first request has turned a configuration error into a runtime
 * one. Fail at construction instead.
 */
export function requireEnv(name: string): string {
  const value = process.env[name];
  if (value === undefined || value === '') {
    throw new Error(`config: ${name} is required`);
  }
  return value;
}
