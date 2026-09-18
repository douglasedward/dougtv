import { describe, expect, it } from 'vitest';
import { bufferAheadSeconds, computeLatencySeconds } from './latency';

describe('computeLatencySeconds', () => {
  it('is the wall-clock gap between now and the frame being shown', () => {
    // hls.js derives playingDate from EXT-X-PROGRAM-DATE-TIME, which
    // the transcoder stamps on every segment. That stamp is the only
    // thing tying playback position back to real time.
    const now = Date.parse('2026-08-20T12:00:08.000Z');
    const playing = new Date('2026-08-20T12:00:00.000Z');

    expect(computeLatencySeconds(playing, now)).toBeCloseTo(8, 3);
  });

  it('is null when the stream carries no program date time', () => {
    // Better to publish nothing than to publish a zero that looks like
    // a spectacular result.
    expect(computeLatencySeconds(null, Date.now())).toBeNull();
  });

  it('is null when the clock disagrees with the stream', () => {
    // A viewer whose clock is behind the encoder's produces a negative
    // latency. That is a clock-skew observation, not a measurement of
    // this pipeline, and it must not enter the series.
    const now = Date.parse('2026-08-20T12:00:00.000Z');
    const playing = new Date('2026-08-20T12:00:05.000Z');

    expect(computeLatencySeconds(playing, now)).toBeNull();
  });

  it('is null for an implausibly large gap', () => {
    const now = Date.parse('2026-08-20T12:00:00.000Z');
    const playing = new Date('2026-08-20T10:00:00.000Z');

    expect(computeLatencySeconds(playing, now)).toBeNull();
  });
});

describe('bufferAheadSeconds', () => {
  const ranges = (spans: Array<[number, number]>) => ({
    length: spans.length,
    start: (i: number) => spans[i][0],
    end: (i: number) => spans[i][1],
  });

  it('measures from the playhead to the end of the range containing it', () => {
    expect(bufferAheadSeconds(ranges([[0, 12]]), 4)).toBeCloseTo(8, 3);
  });

  it('picks the range the playhead is actually in', () => {
    expect(
      bufferAheadSeconds(
        ranges([
          [0, 4],
          [10, 20],
        ]),
        12,
      ),
    ).toBeCloseTo(8, 3);
  });

  it('is zero when the playhead is in a gap', () => {
    expect(
      bufferAheadSeconds(
        ranges([
          [0, 4],
          [10, 20],
        ]),
        6,
      ),
    ).toBe(0);
  });

  it('is zero with nothing buffered', () => {
    expect(bufferAheadSeconds(ranges([]), 0)).toBe(0);
    expect(bufferAheadSeconds(null, 0)).toBe(0);
  });
});
