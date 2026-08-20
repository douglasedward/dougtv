#!/usr/bin/env bash
#
# Phase 1a exit criterion, as an assertion.
#
# Publishes a synthetic stream to a running ingest with ffmpeg, then
# checks that:
#   1. a valid key is accepted and a session row is opened;
#   2. the session row is closed with a reason when publishing stops;
#   3. an invalid key is rejected and creates no row.
#
# Assumes control and ingest are already running and reachable.
set -euo pipefail

RTMP_URL="${RTMP_URL:-rtmp://localhost:1935/live}"
INGEST_HTTP="${INGEST_HTTP:-http://localhost:8080}"
DATABASE_URL="${DATABASE_URL:-postgres://dougtv:dougtv@localhost:5432/dougtv}"
STREAM_KEY="${STREAM_KEY:?STREAM_KEY must be set — run \`make seed\` and export it}"
DURATION="${DURATION:-8}"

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
  -re -f lavfi -i "testsrc=size=1280x720:rate=30" \
  -f lavfi -i "sine=frequency=440" \
  -t "$DURATION" \
  -c:v libx264 -preset ultrafast -tune zerolatency -g 60 \
  -c:a aac -b:a 128k \
  -f flv "$RTMP_URL/$STREAM_KEY"

# The session row is written when the publisher disconnects; give the
# read loop a moment to notice.
sleep 2

echo "==> a session row was opened"
after=$(psql_q "SELECT count(*) FROM stream_session.sessions" | tr -d '[:space:]')
[ "$after" -gt "$before" ] || fail "no new session row (before=$before after=$after)"

echo "==> the session was closed with a reason"
open_rows=$(psql_q "SELECT count(*) FROM stream_session.sessions WHERE ended_at IS NULL" | tr -d '[:space:]')
[ "$open_rows" -eq 0 ] || fail "$open_rows session(s) left open after the publisher disconnected"

reason=$(psql_q "SELECT end_reason FROM stream_session.sessions ORDER BY started_at DESC LIMIT 1" | tr -d '[:space:]')
[ -n "$reason" ] || fail "the most recent session has no end_reason"
echo "    end_reason = $reason"

echo "==> an invalid key is rejected"
if ffmpeg -hide_banner -loglevel error \
     -f lavfi -i "testsrc=size=320x240:rate=15" -t 2 \
     -c:v libx264 -preset ultrafast \
     -f flv "$RTMP_URL/dtv_definitely_not_a_real_key" 2>/dev/null; then
  fail "an invalid stream key was accepted — validation must fail closed"
fi

final=$(psql_q "SELECT count(*) FROM stream_session.sessions" | tr -d '[:space:]')
[ "$final" -eq "$after" ] || fail "a rejected publish created a session row"

echo
echo "PASS: publish accepted, session recorded and closed, bad key refused"
