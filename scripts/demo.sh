#!/usr/bin/env bash
# End-to-end demo on one machine: two nodes, "alice" (has the GPU and the
# model) and "bob" (has nothing). Uses the real llama-server.
#
#   scripts/demo.sh            run the whole demo and stop both nodes
#   scripts/demo.sh --keep     leave both nodes running so you can try them
#
# Needs: go, curl, llama-server (macOS: brew install llama.cpp).
set -euo pipefail
cd "$(dirname "$0")/.."

KEEP=0; [ "${1:-}" = "--keep" ] && KEEP=1
MODEL="${MODEL:-tmp/models/SmolLM2-135M-Instruct-Q4_K_M.gguf}"
MODEL_URL="https://huggingface.co/bartowski/SmolLM2-135M-Instruct-GGUF/resolve/main/SmolLM2-135M-Instruct-Q4_K_M.gguf"
# SHA-256 of the file this address gave on the day the check was added
# (2026-12-28). The address names the branch "main", not a commit, so the
# file behind it can change; then the check fails and the demo stops.
MODEL_SHA256="2e8040ceae7815abe0dcb3540b9995eaa1fa0d2ca9e797d0a635ae4433c68c2d"
DEMO=tmp/demo
A_API=127.0.0.1:8751; B_API=127.0.0.1:8752

say()  { printf '\n\033[1m== %s\033[0m\n' "$*"; }
alice() { PIEDPEER_API_LISTEN=$A_API ./piedpeer --data-dir $DEMO/alice "$@"; }
bob()   { PIEDPEER_API_LISTEN=$B_API ./piedpeer --data-dir $DEMO/bob "$@"; }

say "Build"
go build -o piedpeer ./cmd/piedpeer

if [ ! -f "$MODEL" ]; then
  say "Download a 105 MB test model (SmolLM2-135M, Apache-2.0) from Hugging Face"
  mkdir -p "$(dirname "$MODEL")"
  curl -L --fail --progress-bar -o "$MODEL.download" "$MODEL_URL"
  if command -v sha256sum >/dev/null 2>&1; then
    GOT=$(sha256sum "$MODEL.download" | cut -d' ' -f1)
  else
    GOT=$(shasum -a 256 "$MODEL.download" | cut -d' ' -f1)
  fi
  if [ "$GOT" != "$MODEL_SHA256" ]; then
    rm -f "$MODEL.download"
    echo "The downloaded model is not the expected file (SHA-256 $GOT, expected $MODEL_SHA256). It was deleted." >&2
    exit 1
  fi
  mv "$MODEL.download" "$MODEL"
fi

pkill -f "piedpeer --data-dir $DEMO" 2>/dev/null || true
rm -rf $DEMO; mkdir -p $DEMO

say "Start two nodes"
PIEDPEER_API_LISTEN=$A_API PIEDPEER_P2P_LISTEN=/ip4/127.0.0.1/tcp/4811,/ip4/127.0.0.1/udp/4811/quic-v1 \
  PIEDPEER_NODE_NAME=alice PIEDPEER_MDNS=false ./piedpeer --data-dir $DEMO/alice run > $DEMO/alice.log 2>&1 &
A_PID=$!
PIEDPEER_API_LISTEN=$B_API PIEDPEER_P2P_LISTEN=/ip4/127.0.0.1/tcp/4812,/ip4/127.0.0.1/udp/4812/quic-v1 \
  PIEDPEER_NODE_NAME=bob PIEDPEER_MDNS=false ./piedpeer --data-dir $DEMO/bob run > $DEMO/bob.log 2>&1 &
B_PID=$!
cleanup() { kill $A_PID $B_PID 2>/dev/null || true; wait 2>/dev/null || true; }
[ $KEEP = 1 ] || trap cleanup EXIT
for api in $A_API $B_API; do
  for i in $(seq 1 50); do curl -sf http://$api/health >/dev/null && break; sleep 0.1; done
done

say "Alice imports the model and loads it"
alice model import "$MODEL" --alias smol --serve --redistribution allowed

say "Alice creates a group and invites Bob"
alice group create friends
TOKEN=$(alice group invite --uses 1 --ttl 1h 2>/dev/null)
# On standard input, not as an argument: an argument is seen in the list of processes.
printf '%s\n' "$TOKEN" | bob group join

say "Bob has no model, but sees Alice's"
bob model list

say "Bob calls HIS OWN local API; the answer comes from Alice's llama-server"
curl -sN -D $DEMO/headers.txt http://$B_API/v1/chat/completions -H 'Content-Type: application/json' \
  -d '{"model":"smol","stream":true,"max_tokens":40,"messages":[{"role":"user","content":"Write one sentence about the sea."}]}' \
  | sed -n 's/^data: //p' | grep -v '^\[DONE\]' \
  | python3 -c 'import sys,json
for l in sys.stdin:
    c=json.loads(l).get("choices") or [{}]
    print((c[0].get("delta") or {}).get("content") or "", end="", flush=True)
print()'
grep -i '^x-piedpeer' $DEMO/headers.txt

say "Bob downloads the weights from Alice (no Hugging Face), verified piece by piece"
bob model pull smol
bob model serve smol

say "Now Bob answers locally"
curl -s -D $DEMO/headers.txt http://$B_API/v1/chat/completions -H 'Content-Type: application/json' \
  -d '{"model":"smol","max_tokens":20,"messages":[{"role":"user","content":"Say hello."}]}' \
  | python3 -c 'import sys,json; print(json.load(sys.stdin)["choices"][0]["message"]["content"])'
grep -i '^x-piedpeer-served-by' $DEMO/headers.txt
bob model stop smol

if [ "${STOP_AFTER_PULL:-0}" = 1 ]; then say "Stopping here (STOP_AFTER_PULL=1); both nodes keep running"; echo "kill $A_PID $B_PID"; exit 0; fi

say "Alice pauses sharing: Bob gets a clear error"
alice pause
curl -s http://$B_API/v1/chat/completions -H 'Content-Type: application/json' \
  -d '{"model":"smol","max_tokens":5,"messages":[{"role":"user","content":"hi"}]}'; echo
alice resume

say "Alice removes Bob from the group: Bob is blocked"
BOB_ID=$(bob status | awk '/^Peer ID/{print $3}')
alice group remove "$BOB_ID"
sleep 1
curl -s http://$B_API/v1/chat/completions -H 'Content-Type: application/json' \
  -d '{"model":"smol","max_tokens":5,"messages":[{"role":"user","content":"hi"}]}'; echo

say "Alice's view"
alice status

if [ $KEEP = 1 ]; then
  say "Both nodes are still running"
  echo "  alice API: http://$A_API/v1    bob API: http://$B_API/v1"
  echo "  logs: $DEMO/alice.log  $DEMO/bob.log"
  echo "  stop them: kill $A_PID $B_PID"
fi
