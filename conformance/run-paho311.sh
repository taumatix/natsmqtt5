#!/usr/bin/env bash
# Runs the Eclipse Paho MQTT 3.1.1 interoperability suite (client_test.py) against natsmqtt5 and
# compares each test's result with conformance/paho311-expected.tsv (see conformance/PAHO.md).
# Exits non-zero on ANY difference, a new failure or an expected failure that now passes.
#
# One run, against a fresh nats-server and broker. client_test.py cannot be pointed at another port:
# it hands its whole command line to unittest, which refuses --port, so the broker listens on the
# suite's default, 127.0.0.1:1883, and the suite runs unmodified. Needs go, git and python3 and a
# free port 1883; no container runtime.
set -euo pipefail
export PYTHONDONTWRITEBYTECODE=1

PAHO_SHA=fdab9d2b1ce125385135e5d9f282a0ad315268cc
root=$(cd "$(dirname "$0")/.." && pwd)
work=${WORK_DIR:-$(mktemp -d)}
paho=${PAHO_DIR:-$work/paho}
mkdir -p "$work"
pids=()
trap 'kill "${pids[@]}" 2>/dev/null || true' EXIT

if [ ! -d "$paho/.git" ]; then
  git clone --quiet https://github.com/eclipse/paho.mqtt.testing "$paho"
fi
git -C "$paho" checkout --quiet "$PAHO_SHA"

(cd "$root" && go build -o "$work/nats-server" github.com/nats-io/nats-server/v2 && go build -o "$work/natsmqtt5" ./cmd/natsmqtt5)

wait_tcp() {
  for _ in $(seq 100); do
    (exec 3<>"/dev/tcp/127.0.0.1/$1") 2>/dev/null && return 0
    sleep 0.2
  done
  echo "nothing listening on $1" >&2
  return 1
}

if (exec 3<>"/dev/tcp/127.0.0.1/1883") 2>/dev/null; then
  echo "port 1883 is already in use; the 3.1.1 suite can only talk to it" >&2
  exit 1
fi

rm -rf "$work/js-311"
"$work/nats-server" -js -a 127.0.0.1 -p 24325 -sd "$work/js-311" >"$work/nats-311.log" 2>&1 &
pids+=($!)
wait_tcp 24325
"$work/natsmqtt5" -nats nats://127.0.0.1:24325 -listen 127.0.0.1:1883 >"$work/broker-311.log" 2>&1 &
pids+=($!)
wait_tcp 1883
# Its exit status says only that something failed; the comparison reads the per-test results.
(cd "$paho/interoperability" && python3 client_test.py >"$work/paho-311.txt" 2>&1) || true

python3 "$root/conformance/paho-compare.py" "$@" "$root/conformance/paho311-expected.tsv" \
  "$paho/interoperability/client_test.py" "default=$work/paho-311.txt"
