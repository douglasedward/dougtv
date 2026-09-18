/**
 * Anything beyond this is a broken clock or a stale playlist, not a
 * slow pipeline. Reporting it would poison the percentiles.
 */
const MAX_PLAUSIBLE_SECONDS = 600;

export interface TimeRangesLike {
  readonly length: number;
  start(index: number): number;
  end(index: number): number;
}

/**
 * Glass-to-glass latency, in seconds, or null when it cannot be known.
 *
 * `playingDate` is hls.js's reading of EXT-X-PROGRAM-DATE-TIME at the
 * current playback position — the wall-clock time the transcoder
 * stamped on the frame now on screen. Subtracting it from now gives
 * everything the pipeline spent: encode, package, upload, fetch, and
 * the player's own buffer.
 *
 * Returning null rather than a number is deliberate. A viewer with a
 * skewed clock produces a negative or absurd figure, and a zero
 * published as a measurement looks like a spectacular result.
 */
export function computeLatencySeconds(playingDate: Date | null, nowMs: number): number | null {
  if (playingDate === null) return null;

  const seconds = (nowMs - playingDate.getTime()) / 1000;
  if (!Number.isFinite(seconds) || seconds < 0 || seconds > MAX_PLAUSIBLE_SECONDS) {
    return null;
  }
  return seconds;
}

/**
 * How much media the player holds ahead of its playhead.
 *
 * Reported alongside latency because the two together locate the time:
 * a large buffer with high latency means the player is being cautious,
 * while a small buffer with high latency means the pipeline is slow.
 */
export function bufferAheadSeconds(buffered: TimeRangesLike | null, currentTime: number): number {
  if (buffered === null) return 0;

  for (let i = 0; i < buffered.length; i++) {
    if (currentTime >= buffered.start(i) && currentTime <= buffered.end(i)) {
      return buffered.end(i) - currentTime;
    }
  }
  return 0;
}
