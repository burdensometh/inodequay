#!/bin/sh
set -eu

cd "$(dirname "$0")/.."
work="$(mktemp -d "${TMPDIR:-/tmp}/inodequay-check.XXXXXXXX")"
trap 'rm -rf -- "$work"' EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
export GOTOOLCHAIN=local GOPROXY=off GOSUMDB=off
go version
go build -trimpath -race -o "$work/inodequay" ./cmd/inodequay
INODEQUAY_BIN="$work/inodequay" go test -race -count=1 -timeout=100s -v ./...
