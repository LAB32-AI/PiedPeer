#!/bin/sh
# Builds every binary into dist/:
#   piedpeer               macOS, Apple Silicon + Intel
#   piedpeer-linux-amd64   Linux servers (most VPS)
#   piedpeer-linux-arm64   Linux on ARM (Raspberry Pi 4/5, ARM cloud servers)
# The Linux binaries are static: copy one file to the server, nothing to install.
set -eu
cd "$(dirname "$0")/.."
./scripts/build-mac.sh
for a in amd64 arm64; do
  GOOS=linux GOARCH=$a CGO_ENABLED=0 go build -trimpath -ldflags "-s -w" -o "dist/piedpeer-linux-$a" ./cmd/piedpeer
  echo "built dist/piedpeer-linux-$a"
done
( cd dist && shasum -a 256 piedpeer piedpeer-linux-amd64 piedpeer-linux-arm64 > SHA256SUMS )
# The installer goes with the files it installs: dist/ can be handed over as it is.
cp scripts/install.sh dist/install.sh
