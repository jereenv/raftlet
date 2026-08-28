#!/usr/bin/env bash
#
# demo.sh walks through a leader failover against a running raftlet cluster.
#
# Start the cluster first:
#     docker compose up --build -d
# then run:
#     ./scripts/demo.sh
#
# It writes a key, reads it back from every replica, kills whichever node is
# currently leader, waits for a new one to be elected, and shows that the
# committed write survived and the cluster still accepts writes. Finally it
# restarts the old leader and shows it catching up from its write-ahead log.

set -euo pipefail

NODES=(8001 8002 8003)
RETRIES=${RETRIES:-60}

info() { printf '\n\033[1;36m==> %s\033[0m\n' "$*"; }
fail() { printf '\033[1;31mdemo: %s\033[0m\n' "$*" >&2; exit 1; }

need() { command -v "$1" >/dev/null 2>&1 || fail "$1 is required but not installed"; }
need curl
need docker

# status_of PORT prints the /status JSON for a node, or nothing if it is down.
status_of() { curl -sf --max-time 2 "http://localhost:$1/status" 2>/dev/null || true; }

# field NAME JSON extracts a numeric or bare-string field without needing jq.
field() {
  printf '%s' "$2" | sed -n "s/.*\"$1\":\"\{0,1\}\([^,\"}]*\)\"\{0,1\}.*/\1/p"
}

# leader_port prints the host port of the node that currently reports itself
# leader, or nothing.
leader_port() {
  local port status
  for port in "${NODES[@]}"; do
    status=$(status_of "$port")
    case "$status" in
      *'"state":"leader"'*) printf '%s' "$port"; return 0 ;;
    esac
  done
  return 1
}

wait_for_leader() {
  local i port
  for ((i = 0; i < RETRIES; i++)); do
    if port=$(leader_port); then
      printf '%s' "$port"
      return 0
    fi
    sleep 0.5
  done
  fail "no leader was elected within $((RETRIES / 2)) seconds"
}

show_cluster() {
  local port status
  for port in "${NODES[@]}"; do
    status=$(status_of "$port")
    if [[ -z $status ]]; then
      printf '  localhost:%s  (down)\n' "$port"
    else
      printf '  localhost:%s  %s\n' "$port" "$status"
    fi
  done
}

info "Waiting for a leader"
LEADER_PORT=$(wait_for_leader)
LEADER_ID=$(field id "$(status_of "$LEADER_PORT")")
printf 'leader is node %s on localhost:%s\n' "$LEADER_ID" "$LEADER_PORT"
show_cluster

info "Writing colour=green through the leader"
curl -sS -X PUT "http://localhost:$LEADER_PORT/kv/colour" -d 'green'
printf '\n'

info "Reading it back from every replica (each read takes a ReadIndex barrier)"
for port in "${NODES[@]}"; do
  printf '  localhost:%s  ' "$port"
  curl -sS "http://localhost:$port/kv/colour" || true
  printf '\n'
done

info "Writing through a follower shows the redirect to the leader"
FOLLOWER_PORT=$(for p in "${NODES[@]}"; do [[ $p != "$LEADER_PORT" ]] && { printf '%s' "$p"; break; }; done)
curl -sS -i -X PUT "http://localhost:$FOLLOWER_PORT/kv/ignored" -d 'x' | sed -n '1p;/^Location:/p'

info "Killing the leader (node $LEADER_ID)"
docker compose stop "raftlet-$LEADER_ID" >/dev/null
show_cluster

info "Waiting for a new leader"
NEW_PORT=$(wait_for_leader)
NEW_ID=$(field id "$(status_of "$NEW_PORT")")
[[ $NEW_ID == "$LEADER_ID" ]] && fail "the old leader is still leading"
printf 'node %s took over on localhost:%s\n' "$NEW_ID" "$NEW_PORT"
show_cluster

info "The committed write survived the election"
curl -sS "http://localhost:$NEW_PORT/kv/colour"
printf '\n'

info "The cluster still accepts writes with one node down"
curl -sS -X PUT "http://localhost:$NEW_PORT/kv/after" -d 'failover'
printf '\n'

info "Restarting node $LEADER_ID; it recovers from its write-ahead log and catches up"
docker compose start "raftlet-$LEADER_ID" >/dev/null
for ((i = 0; i < RETRIES; i++)); do
  status=$(status_of "$LEADER_PORT")
  case "$status" in
    *'"leader":'[123]*) break ;;
  esac
  sleep 0.5
done
show_cluster

info "The restarted node has the write it never saw"
curl -sS "http://localhost:$LEADER_PORT/kv/after"
printf '\n\n'
printf 'Demo complete. Tear the cluster down with: docker compose down -v\n'
