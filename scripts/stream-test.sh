#!/usr/bin/env bash
#
# Phase 1b exit criterion, as an assertion.
#
# Publishes a synthetic stream to a running ingest with ffmpeg, then
# checks that:
#   1. a valid key is accepted and a session row is opened;
#   2. the master playlist and all three renditions are published;
#   3. every segment a playlist lists is actually fetchable;
#   4. the session row is closed, with a reason and its renditions;
#   5. an invalid key is rejected and creates no row.
#
# Assumes control, ingest, transcoder and the S3 origin are already running.
set -euo pipefail

RTMP_URL="${RTMP_URL:-rtmp://localhost:1935/live}"
INGEST_HTTP="${INGEST_HTTP:-http://localhost:8080}"
DATABASE_URL="${DATABASE_URL:-postgres://dougtv:dougtv@localhost:5432/dougtv}"
STREAM_KEY="${STREAM_KEY:?STREAM_KEY must be set — run \`make seed\` and export it}"
DURATION="${DURATION:-15}"
HLS_BASE="${HLS_BASE:-http://localhost:9000/dougtv-hls}"
CHANNEL_SLUG="${CHANNEL_SLUG:-}"
INPUT_SIZE="${FFMPEG_INPUT_SIZE:-1280x720}"

# Prefer a local psql. The docker fallback uses --network host, which does
# not reach the host's Postgres on macOS, so it is the second choice.
if command -v psql >/dev/null 2>&1; then
  psql_q() { psql "$DATABASE_URL" -tAc "$1"; }
elif docker ps --format '{{.Names}}' | grep -q '^compose-postgres-1$'; then
  psql_q() { docker exec compose-postgres-1 psql -U dougtv -d dougtv -tAc "$1"; }
else
  psql_q() {
    docker run --rm --network host -e PGPASSWORD=dougtv postgres:16-alpine \
      psql "$DATABASE_URL" -tAc "$1"
  }
fi

fail() {
  echo "FAIL: $*" >&2
  exit 1
}

echo "==> ingest is up?"
curl -fsS "$INGEST_HTTP/healthz" >/dev/null || fail "ingest /healthz did not answer"

before=$(psql_q "SELECT count(*) FROM stream_session.sessions" | tr -d '[:space:]')

echo "==> publishing ${DURATION}s of test video to $RTMP_URL"
ffmpeg -hide_banner -loglevel error \
  -re -f lavfi -i "testsrc=size=$INPUT_SIZE:rate=30" \
  -f lavfi -i "sine=frequency=440" \
  -t "$DURATION" \
  -c:v libx264 -preset ultrafast -tune zerolatency -g 60 \
  -c:a aac -b:a 128k \
  -f flv "$RTMP_URL/$STREAM_KEY"

# The session row is written when the publisher disconnects; give the
# read loop a moment to notice. The full chain is longer than one poll
# interval: ffmpeg has to flush three renditions and exit, then the
# publisher's final sync pass has to upload what it flushed, then
# control has to answer EndSession — measured at ~7s end to end on a
# dev laptop, hence the margin here.
sleep 8

echo "==> a session row was opened"
after=$(psql_q "SELECT count(*) FROM stream_session.sessions" | tr -d '[:space:]')
[ "$after" -gt "$before" ] || fail "no new session row (before=$before after=$after)"

echo "==> the session was closed with a reason"
open_rows=$(psql_q "SELECT count(*) FROM stream_session.sessions WHERE ended_at IS NULL" | tr -d '[:space:]')
[ "$open_rows" -eq 0 ] || fail "$open_rows session(s) left open after the publisher disconnected"

reason=$(psql_q "SELECT end_reason FROM stream_session.sessions ORDER BY started_at DESC LIMIT 1" | tr -d '[:space:]')
[ -n "$reason" ] || fail "the most recent session has no end_reason"
echo "    end_reason = $reason"

echo "==> the channel slug for the session"
if [ -z "$CHANNEL_SLUG" ]; then
  CHANNEL_SLUG=$(psql_q "SELECT c.slug
                           FROM channel.channels c
                           JOIN stream_session.sessions s ON s.channel_id = c.id
                          ORDER BY s.started_at DESC
                          LIMIT 1" | tr -d '[:space:]')
fi
[ -n "$CHANNEL_SLUG" ] || fail "could not determine the channel slug"
echo "    slug = $CHANNEL_SLUG"

echo "==> the master playlist is published"
master=$(curl -fsS "$HLS_BASE/live/$CHANNEL_SLUG/master.m3u8") \
  || fail "master.m3u8 was not readable at $HLS_BASE/live/$CHANNEL_SLUG/master.m3u8"
grep -q '^#EXTM3U' <<<"$master" || fail "master.m3u8 is not a playlist"

echo "==> all three renditions are present"
for rendition in 1080p 720p 480p; do
  grep -q "$rendition/index.m3u8" <<<"$master" \
    || fail "master.m3u8 does not reference $rendition"

  media=$(curl -fsS "$HLS_BASE/live/$CHANNEL_SLUG/$rendition/index.m3u8") \
    || fail "$rendition/index.m3u8 was not readable"

  # PROGRAM-DATE-TIME is what the player computes latency from. A
  # playlist without it publishes no latency series at all.
  grep -q 'EXT-X-PROGRAM-DATE-TIME' <<<"$media" \
    || fail "$rendition/index.m3u8 carries no EXT-X-PROGRAM-DATE-TIME"

  segment=$(grep -m1 '\.ts$' <<<"$media") \
    || fail "$rendition/index.m3u8 lists no segments"

  # Every playlist entry must be fetchable. A 404 here is the
  # segment-before-playlist ordering rule having been broken.
  curl -fsS -o /dev/null "$HLS_BASE/live/$CHANNEL_SLUG/$rendition/$segment" \
    || fail "$rendition/$segment is listed in the playlist but not stored"
  echo "    $rendition ok ($segment)"
done

echo "==> the session recorded its renditions"
renditions=$(psql_q "SELECT renditions FROM stream_session.sessions ORDER BY started_at DESC LIMIT 1")
grep -q '1080p' <<<"$renditions" \
  || fail "the session row has no renditions: $renditions"
echo "    renditions = $renditions"

echo "==> an invalid key is rejected"
if ffmpeg -hide_banner -loglevel error \
     -f lavfi -i "testsrc=size=$INPUT_SIZE:rate=15" -t 2 \
     -c:v libx264 -preset ultrafast \
     -f flv "$RTMP_URL/dtv_definitely_not_a_real_key" 2>/dev/null; then
  fail "an invalid stream key was accepted — validation must fail closed"
fi

final=$(psql_q "SELECT count(*) FROM stream_session.sessions" | tr -d '[:space:]')
[ "$final" -eq "$after" ] || fail "a rejected publish created a session row"

echo
echo "PASS: publish accepted, session recorded and closed, bad key refused"
