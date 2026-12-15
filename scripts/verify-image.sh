#!/usr/bin/env bash
# Smoke-test a built image with docker-compose.image.yml: 2 instances + Redis +
# nginx + fake upstreams. Fails if the image doesn't serve and queue correctly.
#   WR_IMAGE=waiting-room:dev ./scripts/verify-image.sh       # local build (make image)
#   WR_IMAGE=ghcr.io/pchikoian/waiting-room:latest ./scripts/verify-image.sh
#   KEEP=1 ...  leaves the stack running afterwards
set -euo pipefail
cd "$(dirname "$0")/.."
export WR_IMAGE=${WR_IMAGE:-ghcr.io/pchikoian/waiting-room:latest}
DC=(docker compose -p wr-image -f docker-compose.image.yml)

fail() { echo "FAIL: $*"; "${DC[@]}" logs wr1 wr2 nginx | tail -50; exit 1; }
cleanup() { [[ ${KEEP:-} == 1 ]] || "${DC[@]}" down -v --remove-orphans >/dev/null 2>&1; }
trap cleanup EXIT

echo "== image: $WR_IMAGE"
"${DC[@]}" down -v --remove-orphans >/dev/null 2>&1 || true   # fresh Redis = predictable queue
"${DC[@]}" up -d --quiet-pull

echo "== waiting for both instances to be ready (Redis reachable)"
for port in 9081 9082; do
  for _ in $(seq 1 30); do
    curl -fsS "localhost:$port/readyz" >/dev/null 2>&1 && break
    sleep 1
  done
  curl -fsS "localhost:$port/readyz" >/dev/null || fail "instance on :$port not ready"
done

echo "== request through nginx reaches the fake upstream"
for _ in $(seq 1 10); do
  body=$(curl -fsS -H 'Host: site-b.localhost' localhost:8080/ 2>/dev/null) && break
  sleep 1
done
grep -q 'Name: site-b' <<<"${body:-}" || fail "site-b did not reach upstream-b: ${body:-<no response>}"

echo "== metrics endpoint"
curl -fsS localhost:9081/metrics | grep -q '^waiting_room_' || fail "no waiting_room_ metrics"

echo "== queue: site-a allows 2 active users, so 4 users => 2 inside, 2 waiting"
out=$(USERS=4 SITE=site-a ./scripts/simulate-limit.sh)
echo "$out"
inside=$(grep -c '^user .*: inside' <<<"$out" || true)
waiting=$(grep -c '^user .*: WAITING ROOM' <<<"$out" || true)
[[ $inside == 2 && $waiting == 2 ]] || fail "expected 2 inside / 2 waiting, got $inside / $waiting"

echo "PASS: $WR_IMAGE"
