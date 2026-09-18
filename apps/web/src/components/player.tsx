'use client';

import { useCallback, useEffect, useRef, useState } from 'react';
import type Hls from 'hls.js';
import { bufferAheadSeconds, computeLatencySeconds } from '../lib/latency';

const HLS_BASE = process.env.NEXT_PUBLIC_HLS_BASE_URL ?? 'http://localhost:9000/dougtv-hls';
const CONTROL_URL = process.env.NEXT_PUBLIC_CONTROL_URL ?? 'http://localhost:3000';

/**
 * Often enough to see a degradation while it is happening, rarely
 * enough that ten thousand viewers are not a load test of control.
 */
const REPORT_INTERVAL_MS = 5000;

interface Level {
  index: number;
  height: number;
}

export function Player({ slug }: { slug: string }): React.ReactElement {
  const videoRef = useRef<HTMLVideoElement>(null);
  const hlsRef = useRef<Hls | null>(null);

  const [levels, setLevels] = useState<Level[]>([]);
  const [currentLevel, setCurrentLevel] = useState(-1);
  const [latency, setLatency] = useState<number | null>(null);
  const [error, setError] = useState<string | null>(null);

  const src = `${HLS_BASE}/live/${slug}/master.m3u8`;

  useEffect(() => {
    const video = videoRef.current;
    if (video === null) return;

    let cancelled = false;
    let hls: Hls | null = null;

    // hls.js is imported dynamically: it touches browser globals at
    // module scope, and Next renders this file on the server first.
    void import('hls.js').then(({ default: HlsClass }) => {
      if (cancelled) return;

      if (!HlsClass.isSupported()) {
        // Safari plays HLS natively and has no MSE for hls.js to use.
        // Latency there comes from video.getStartDate(); the quality
        // selector is the browser's own.
        video.src = src;
        return;
      }

      hls = new HlsClass({ enableWorker: true });
      hlsRef.current = hls;
      hls.loadSource(src);
      hls.attachMedia(video);

      hls.on(HlsClass.Events.MANIFEST_PARSED, (_event, data) => {
        setLevels(data.levels.map((l, index) => ({ index, height: l.height })));
        void video.play().catch(() => {
          // Autoplay is routinely blocked; the controls are there.
        });
      });

      hls.on(HlsClass.Events.LEVEL_SWITCHED, (_event, data) => {
        setCurrentLevel(data.level);
      });

      hls.on(HlsClass.Events.ERROR, (_event, data) => {
        if (!data.fatal) return;
        // A live stream that has not started yet 404s its playlist.
        // That is the normal state before a broadcaster connects, so
        // it is reported as a message rather than thrown.
        setError(`${data.type}: ${data.details}`);
      });
    });

    return () => {
      cancelled = true;
      hls?.destroy();
      hlsRef.current = null;
    };
  }, [src]);

  const report = useCallback(() => {
    const video = videoRef.current;
    if (video === null) return;

    const playingDate = hlsRef.current?.playingDate ?? null;
    const seconds = computeLatencySeconds(playingDate, Date.now());
    setLatency(seconds);
    if (seconds === null) return;

    const body = {
      channelSlug: slug,
      latencySeconds: seconds,
      bufferSeconds: bufferAheadSeconds(video.buffered, video.currentTime),
      rendition: levels.find((l) => l.index === currentLevel)?.height
        ? `${levels.find((l) => l.index === currentLevel)?.height}p`
        : undefined,
    };

    // keepalive so a report in flight survives the viewer navigating
    // away, and a swallowed rejection so a metrics endpoint being down
    // never interrupts playback.
    void fetch(`${CONTROL_URL}/api/v1/playback-metrics`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify(body),
      keepalive: true,
    }).catch(() => undefined);
  }, [slug, levels, currentLevel]);

  useEffect(() => {
    const id = setInterval(report, REPORT_INTERVAL_MS);
    return () => clearInterval(id);
  }, [report]);

  return (
    <div>
      <video ref={videoRef} controls playsInline style={{ width: '100%', maxWidth: 960 }} />

      <div>
        <label htmlFor="quality">Quality </label>
        <select
          id="quality"
          value={currentLevel}
          onChange={(e) => {
            const level = Number(e.target.value);
            setCurrentLevel(level);
            if (hlsRef.current !== null) {
              // -1 hands the decision back to hls.js's ABR, which is
              // the default the spec asks to leave on.
              hlsRef.current.currentLevel = level;
            }
          }}
        >
          <option value={-1}>Auto</option>
          {levels.map((l) => (
            <option key={l.index} value={l.index}>
              {l.height}p
            </option>
          ))}
        </select>
      </div>

      <p>Latency: {latency === null ? '—' : `${latency.toFixed(1)}s`}</p>
      {error !== null && <p role="alert">{error}</p>}
    </div>
  );
}
