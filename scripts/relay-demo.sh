#!/usr/bin/env bash
# Relay demo on one machine: a relay server plus three nodes that cannot be
# dialled at all (as if all were behind NATs). Everything between them goes
# through the relay: requests, answers and the model file itself. The relay
# is set to cut every connection after 32 MB, so the 100 MB download has to
# connect again several times. Uses the real llama-server.
#
#   scripts/relay-demo.sh
#   RELAY_ADDRS="/ip4/…/tcp/4801/p2p/…" scripts/relay-demo.sh   use an existing relay
#
# Needs: go, curl, llama-server (macOS: brew install llama.cpp), and the test
# model that scripts/demo.sh downloads.
set -euo pipefail
cd "$(dirname "$0")/.."

MODEL="${MODEL:-tmp/models/SmolLM2-135M-Instruct-Q4_K_M.gguf}"
DEMO=tmp/relaydemo
A_API=127.0.0.1:8761; B_API=127.0.0.1:8762; C_API=127.0.0.1:8763

say()  { printf '\n\033[1m== %s\033[0m\n' "$*"; }
alice() { PIEDPEER_API_LISTEN=$A_API ./piedpeer --data-dir $DEMO/alice "$@"; }
bob()   { PIEDPEER_API_LISTEN=$B_API ./piedpeer --data-dir $DEMO/bob "$@"; }
carol() { PIEDPEER_API_LISTEN=$C_API ./piedpeer --data-dir $DEMO/carol "$@"; }

[ -f "$MODEL" ] || { echo "Run scripts/demo.sh once first: it downloads the test model."; exit 1; }
say "Build"
go build -o piedpeer ./cmd/piedpeer
pkill -f "piedpeer --data-dir $DEMO" 2>/dev/null || true
rm -rf $DEMO; mkdir -p $DEMO

R_PID=
if [ -n "${RELAY_ADDRS:-}" ]; then
  say "Using the relay at: $RELAY_ADDRS"
else
  say "Start a relay server (on a real server this is: piedpeer relay)"
  mkdir -p $DEMO/relay
  printf '[relay]\nconnection_mb = 32\n' > $DEMO/relay/config.toml
  PIEDPEER_P2P_LISTEN=/ip4/127.0.0.1/tcp/4820,/ip4/127.0.0.1/udp/4820/quic-v1 \
    ./piedpeer --data-dir $DEMO/relay relay > $DEMO/relay.log 2>&1 &
  R_PID=$!
  for i in $(seq 1 50); do grep -q '/p2p/' $DEMO/relay.log 2>/dev/null && break; sleep 0.1; done
  RELAY_ADDRS=$(grep -o '/ip4/[^ ]*/p2p/[A-Za-z0-9]*' $DEMO/relay.log | tr '\n' ' ')
  sed -n '2,14p' $DEMO/relay.log
fi

say "Start three nodes that accept no incoming connections"
for n in alice bob carol; do
  api=$A_API; [ $n = bob ] && api=$B_API; [ $n = carol ] && api=$C_API
  PIEDPEER_API_LISTEN=$api PIEDPEER_P2P_LISTEN= PIEDPEER_P2P_REACHABILITY=private \
    PIEDPEER_NODE_NAME=$n PIEDPEER_MDNS=false ./piedpeer --data-dir $DEMO/$n run > $DEMO/$n.log 2>&1 &
  eval "${n}_PID=$!"
done
cleanup() { kill $R_PID $alice_PID $bob_PID $carol_PID 2>/dev/null || true; wait 2>/dev/null || true; }
trap cleanup EXIT
for api in $A_API $B_API $C_API; do
  for i in $(seq 1 50); do curl -sf http://$api/health >/dev/null && break; sleep 0.1; done
done

say "The relay's operator lets Alice's groups use it: a relay serves only the groups it was told"
ALICE_ID=$(alice status | awk '/^Peer ID/ {print $3}')
if [ -n "$R_PID" ]; then
  ./piedpeer --data-dir $DEMO/relay relay allow "$ALICE_ID"
  sleep 4   # the running relay reads its list every 3 seconds
else
  echo "This relay is not run by the demo. Its operator has to run:  piedpeer relay allow $ALICE_ID"
fi

say "Alice loads a model, creates a group and names the relay"
alice model import "$MODEL" --alias smol --serve --redistribution allowed
alice group create friends
alice group share --all --group friends
alice group relay add $RELAY_ADDRS

say "Alice invites Bob. The invite carries the relay, so Bob configures nothing"
TOKEN=$(alice group invite --uses 2 --ttl 1h 2>/dev/null)
# The token goes on standard input, not as an argument: an argument is seen in the list of processes.
for i in $(seq 1 20); do printf '%s\n' "$TOKEN" | bob group join 2>$DEMO/join.err && break; sleep 1; done
[ -s $DEMO/join.err ] && { cat $DEMO/join.err; exit 1; }
bob status

say "Bob calls his own local API; the answer comes from Alice through the relay"
curl -s -D $DEMO/headers.txt http://$B_API/v1/chat/completions -H 'Content-Type: application/json' \
  -d '{"model":"smol","max_tokens":30,"messages":[{"role":"user","content":"Write one sentence about the sea."}]}' \
  | python3 -c 'import sys,json; print(json.load(sys.stdin)["choices"][0]["message"]["content"])'
grep -i '^x-piedpeer' $DEMO/headers.txt

say "Bob downloads the model. Every byte goes Alice -> relay -> Bob, and the relay cuts at 32 MB"
time bob model pull smol

say "Carol joins and downloads it too: from Alice and from Bob, both through the relay"
for i in $(seq 1 20); do printf '%s\n' "$TOKEN" | carol group join 2>$DEMO/join.err && break; sleep 1; done
[ -s $DEMO/join.err ] && { cat $DEMO/join.err; exit 1; }
sleep 6   # Carol's node needs a moment to reach Bob through the relay
time carol model pull smol
carol model list
grep 'relay status' $DEMO/relay.log | tail -1 || true

say "Done"
