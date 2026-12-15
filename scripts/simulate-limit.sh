#!/usr/bin/env bash
# Send USERS fresh browsers (separate cookie jars) at a site in the running
# dev stack (`make up`) and show who gets in and who lands in the waiting room.
#   USERS=8 SITE=site-a ./scripts/simulate-limit.sh
set -euo pipefail
SITE=${SITE:-site-a}
HOST=${HOST:-$SITE.localhost}
URL=${URL:-http://localhost:8080}
USERS=${USERS:-6}
ADMIN_TOKEN=${ADMIN_TOKEN:-dev-admin-token}

jars=$(mktemp -d)
trap 'rm -rf "$jars"' EXIT

stats() {
  docker compose exec -T wr1 curl -s -H "Authorization: Bearer $ADMIN_TOKEN" \
    "localhost:9090/__wr/admin/sites/$SITE/stats"
  echo
}

echo "== before: $(stats)"
for i in $(seq 1 "$USERS"); do
  jar="$jars/$i"
  body=$(curl -s -c "$jar" -b "$jar" -H "Host: $HOST" -H 'Accept: text/html' "$URL/")
  if grep -q '__wr/status' <<<"$body"; then
    st=$(curl -s -c "$jar" -b "$jar" -H "Host: $HOST" "$URL/__wr/status")
    printf 'user %2d: WAITING ROOM  %s\n' "$i" "$st"
  else
    printf 'user %2d: inside (reached the ticket system)\n' "$i"
  fi
done
echo "== after: $(stats)"
echo "(Sessions from earlier runs count toward the limit until they idle out.)"
