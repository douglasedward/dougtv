import { generateStreamKey, hashStreamKey } from './stream-key';

describe('stream keys', () => {
  it('generates a prefixed, high-entropy key', () => {
    const key = generateStreamKey();
    expect(key).toMatch(/^dtv_[A-Za-z0-9_-]{43}$/);
  });

  it('generates a different key every time', () => {
    const keys = new Set(Array.from({ length: 100 }, () => generateStreamKey()));
    expect(keys.size).toBe(100);
  });

  it('hashes to stable 64-character hex', () => {
    const hash = hashStreamKey('dtv_example');
    expect(hash).toMatch(/^[0-9a-f]{64}$/);
    expect(hashStreamKey('dtv_example')).toBe(hash);
  });

  it('produces different hashes for different keys', () => {
    expect(hashStreamKey('a')).not.toBe(hashStreamKey('b'));
  });
});
