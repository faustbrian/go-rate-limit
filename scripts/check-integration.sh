#!/bin/sh
set -eu

: "${VALKEY_ADDRESS:?set VALKEY_ADDRESS to a disposable Valkey 9 instance}"
: "${POSTGRES_URL:?set POSTGRES_URL to a disposable PostgreSQL database}"

# The backends are nested modules; test each in its own module.
(cd valkey && GOWORK=off go test -race -count=1 ./...)
(cd postgres && GOWORK=off go test -race -count=1 ./...)
