import { createHash, randomBytes } from 'node:crypto';

const KEY_BYTES = 32;
const PREFIX = 'dtv_';

/**
 * A stream key is a bearer token, not a password.
 *
 * 32 random bytes is 256 bits of entropy, so there is no dictionary to
 * attack and no rainbow table to precompute. That is why the hash below
 * is SHA-256 rather than argon2 or bcrypt: a slow KDF would buy no
 * security here and would consume most of the 200 ms validation budget
 * that `ingest` has on every publish. Password hashing arrives with
 * passwords.
 */
export function generateStreamKey(): string {
  return PREFIX + randomBytes(KEY_BYTES).toString('base64url');
}

export function hashStreamKey(key: string): string {
  return createHash('sha256').update(key, 'utf8').digest('hex');
}
