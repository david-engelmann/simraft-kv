#!/bin/sh
# Live 3-node localhost TCP nemesis drill for simraft-node.
# Boots 3 durable members, discovers the current leader via `client status`,
# kills the leader with SIGKILL, verifies continued linearizable reads/writes
# across the surviving 2-node quorum, restarts the killed member, and waits
# until `status --json` confirms its `last_applied` caught up.
set -eu

SCRIPT_DIR="$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)"
REPO_ROOT="$(CDPATH='' cd -- "${SCRIPT_DIR}/.." && pwd)"

WORK_DIR=""
PID_1=""
PID_2=""
PID_3=""
killed_addr=""

cleanup() {
  for pid in "$PID_1" "$PID_2" "$PID_3"; do
    if [ -n "$pid" ]; then
      kill "$pid" 2>/dev/null || true
    fi
  done
  for pid in "$PID_1" "$PID_2" "$PID_3"; do
    if [ -n "$pid" ]; then
      wait "$pid" 2>/dev/null || true
    fi
  done
  if [ -n "$WORK_DIR" ] && [ -d "$WORK_DIR" ]; then
    rm -rf "$WORK_DIR"
  fi
}

trap cleanup EXIT INT TERM HUP

locate_node_bin() {
  if [ -n "${SIMRAFT_NODE_BIN:-}" ] && [ -x "${SIMRAFT_NODE_BIN}" ]; then
    printf '%s\n' "${SIMRAFT_NODE_BIN}"
    return 0
  fi
  for candidate in \
    "${REPO_ROOT}/target/release/simraft-node" \
    "${REPO_ROOT}/target/debug/simraft-node" \
    "${REPO_ROOT}/target/release/simraft-node.exe" \
    "${REPO_ROOT}/target/debug/simraft-node.exe"
  do
    if [ -f "$candidate" ]; then
      printf '%s\n' "$candidate"
      return 0
    fi
  done
  if command -v simraft-node >/dev/null 2>&1; then
    command -v simraft-node
    return 0
  fi
  printf 'live_nemesis_drill.sh: simraft-node binary not found; build with cargo build --bin simraft-node\n' >&2
  exit 1
}

NODE_BIN="$(locate_node_bin)"
WORK_DIR="$(mktemp -d "${TMPDIR:-/tmp}/simraft-nemesis.XXXXXX")"
mkdir -p "${WORK_DIR}/n1" "${WORK_DIR}/n2" "${WORK_DIR}/n3"

ports="$(python3 - <<'PY'
import socket
socks = []
for _ in range(3):
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(("127.0.0.1", 0))
    socks.append(s)
print(" ".join(str(s.getsockname()[1]) for s in socks))
for s in socks:
    s.close()
PY
)"
PORT_1="${ports%% *}"
rest="${ports#* }"
PORT_2="${rest%% *}"
PORT_3="${rest#* }"

ADDR_1="127.0.0.1:${PORT_1}"
ADDR_2="127.0.0.1:${PORT_2}"
ADDR_3="127.0.0.1:${PORT_3}"

spawn_member() {
  id="$1"
  dir="${WORK_DIR}/n${id}"
  log="${WORK_DIR}/n${id}.log"
  "$NODE_BIN" serve --id "$id" --data-dir "$dir" --tick-ms 25 \
    --member "1@${ADDR_1}" --member "2@${ADDR_2}" --member "3@${ADDR_3}" \
    >>"$log" 2>&1 &
  printf '%s\n' "$!"
}

printf '[nemesis] booting 3-node cluster at %s, %s, %s\n' "$ADDR_1" "$ADDR_2" "$ADDR_3"
PID_1="$(spawn_member 1)"
PID_2="$(spawn_member 2)"
PID_3="$(spawn_member 3)"

put1="$("$NODE_BIN" client --server "$ADDR_1" put drill/epoch 1)"
[ "$put1" = "ok" ] || { printf 'expected put ok, got %s\n' "$put1" >&2; exit 1; }

# Discover which member holds the Leader role via `client status --json`.
leader_id=""
survivor_addr=""
for pair in "1:${ADDR_1}" "2:${ADDR_2}" "3:${ADDR_3}"; do
  id="${pair%%:*}"
  addr="${pair#*:}"
  st="$("$NODE_BIN" client --server "$addr" status --json)"
  case "$st" in
    *'"role":"Leader"'*)
      leader_id="$id"
      ;;
    *)
      if [ -z "$survivor_addr" ]; then
        survivor_addr="$addr"
      fi
      ;;
  esac
done

[ -n "$leader_id" ] || { printf '[nemesis] failed to locate initial leader\n' >&2; exit 1; }
printf '[nemesis] killing leader n%s with SIGKILL\n' "$leader_id"
case "$leader_id" in
  1) kill -KILL "$PID_1" 2>/dev/null || true; wait "$PID_1" 2>/dev/null || true; PID_1=""; killed_addr="$ADDR_1" ;;
  2) kill -KILL "$PID_2" 2>/dev/null || true; wait "$PID_2" 2>/dev/null || true; PID_2=""; killed_addr="$ADDR_2" ;;
  3) kill -KILL "$PID_3" 2>/dev/null || true; wait "$PID_3" 2>/dev/null || true; PID_3=""; killed_addr="$ADDR_3" ;;
esac

# Continue serving linearizable writes and reads on the 2-node majority.
put2="$("$NODE_BIN" client --server "$survivor_addr" put drill/epoch 2)"
[ "$put2" = "ok" ] || { printf 'expected post-kill put ok, got %s\n' "$put2" >&2; exit 1; }
val2="$("$NODE_BIN" client --server "$survivor_addr" get drill/epoch)"
[ "$val2" = "2" ] || { printf 'expected get=2 after failover, got %s\n' "$val2" >&2; exit 1; }

target_applied="$(python3 -c 'import json,sys; print(json.loads(sys.argv[1])["last_applied"])' \
  "$("$NODE_BIN" client --server "$survivor_addr" status --json)")"

printf '[nemesis] restarting killed member n%s and waiting for last_applied >= %s\n' "$leader_id" "$target_applied"
case "$leader_id" in
  1) PID_1="$(spawn_member 1)" ;;
  2) PID_2="$(spawn_member 2)" ;;
  3) PID_3="$(spawn_member 3)" ;;
esac

caught_up=0
i=0
while [ "$i" -lt 40 ]; do
  st="$("$NODE_BIN" client --server "$killed_addr" status --json 2>/dev/null || true)"
  if [ -n "$st" ]; then
    cur_applied="$(python3 -c 'import json,sys; print(json.loads(sys.argv[1])["last_applied"])' "$st" 2>/dev/null || echo 0)"
    if [ "$cur_applied" -ge "$target_applied" ]; then
      caught_up=1
      break
    fi
  fi
  i=$((i + 1))
  sleep 0.25
done

if [ "$caught_up" -ne 1 ]; then
  printf '[nemesis] restarted member n%s did not catch up to applied=%s in time\n' "$leader_id" "$target_applied" >&2
  exit 1
fi

printf '[nemesis] verified failover under SIGKILL and catch-up of restarted n%s (applied>=%s)\n' "$leader_id" "$target_applied"
