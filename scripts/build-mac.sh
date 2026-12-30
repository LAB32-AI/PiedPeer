#!/bin/sh
# Builds dist/piedpeer: one binary for both Apple Silicon and Intel Macs.
set -eu
cd "$(dirname "$0")/.."
mkdir -p dist
for a in arm64 amd64; do
  GOOS=darwin GOARCH=$a CGO_ENABLED=0 go build -trimpath -ldflags "-s -w" -o "dist/piedpeer-$a" ./cmd/piedpeer
done
lipo -create -output dist/piedpeer dist/piedpeer-arm64 dist/piedpeer-amd64
rm dist/piedpeer-arm64 dist/piedpeer-amd64
codesign -s - -f dist/piedpeer   # ad hoc signature; Apple Silicon refuses unsigned code
echo "built dist/piedpeer ($(lipo -archs dist/piedpeer))"
