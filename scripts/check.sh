#!/usr/bin/env bash
# Runs this repository's checks for every Go module in it. CI runs the same
# script, so a local run reproduces CI apart from service containers.
#
#   scripts/check.sh            vet, tests, lint and vulnerability scan
#   scripts/check.sh test       one step only: vet, test, lint, vuln or gosec
#   API_BASE=<commit> scripts/check.sh api
#                               fail on incompatible API changes since <commit>
#
# Every module except tools/ is checked through a temporary go.work, so a
# nested module builds against the root module at this commit rather than the
# version pinned in its go.mod. Tool versions come from tools/go.mod.
#
# Per-module settings (edit to suit this repository):
#   RACE_MODULES  modules whose tests run with -race ("." is the root)
#   GOSEC_MODULES modules that must pass gosec
#   API_MODULES   modules whose exported API must stay compatible
#   TEST_TAGS     build tags for go vet and go test, e.g. "integration"
set -euo pipefail

RACE_MODULES=(. postgres valkey)
GOSEC_MODULES=(. postgres valkey)
API_MODULES=(. postgres valkey)
TEST_TAGS=""

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$root"
# go tool -modfile cannot run in workspace mode, so tools see each module alone.
tool() { GOWORK=off go tool -modfile="$root/tools/go.mod" "$@"; }
contains() { local item="$1"; shift; for entry in "$@"; do [[ "$entry" == "$item" ]] && return 0; done; return 1; }

modules=()
while IFS= read -r module; do modules+=("$module"); done < <(
  find . -name go.mod -not -path './tools/*' -not -path '*/testdata/*' -not -path './.git/*' -exec dirname {} \; |
    sed 's|^\./||' | sort
)

work="$(mktemp -d)"
trap 'git worktree remove --force "$work/base" 2>/dev/null || true; rm -rf "$work"' EXIT
export GOWORK="$work/go.work"
go work init
for module in "${modules[@]}"; do go work use "$module"; done

steps=("${@:-vet test lint vuln gosec}")
read -r -a steps <<<"${steps[*]}"
tags=()
[[ -n "$TEST_TAGS" ]] && tags=(-tags="$TEST_TAGS")

for module in "${modules[@]}"; do
  for step in "${steps[@]}"; do
    case "$step" in
      vet)
        echo "== $module: go vet"
        (cd "$module" && go vet ${tags[@]+"${tags[@]}"} ./...) ;;
      test)
        race=()
        contains "$module" ${RACE_MODULES[@]+"${RACE_MODULES[@]}"} && race=(-race)
        echo "== $module: go test ${race[*]}"
        (cd "$module" && go test ${tags[@]+"${tags[@]}"} ${race[@]+"${race[@]}"} ./...) ;;
      lint)
        echo "== $module: glippy"
        # glippy reads contract files relative to the module, so a module's
        # .glippy-contracts.toml is added to its copy of the config.
        config="$root/.glippy.toml"
        if [[ -f "$module/.glippy-contracts.toml" ]]; then
          config="$work/glippy-${module//\//_}.toml"
          awk '{ print } /^\[analysis\]$/ { print "contract-files = [\".glippy-contracts.toml\"]" }' "$root/.glippy.toml" >"$config"
        fi
        (cd "$module" && tool glippy lint --config="$config" --reporter=text --color=never ./...) ;;
      vuln)
        echo "== $module: govulncheck"
        (cd "$module" && tool govulncheck ./...) ;;
      gosec)
        contains "$module" ${GOSEC_MODULES[@]+"${GOSEC_MODULES[@]}"} || continue
        echo "== $module: gosec"
        (cd "$module" && tool gosec -quiet -exclude-generated ./...) ;;
      api)
        contains "$module" ${API_MODULES[@]+"${API_MODULES[@]}"} || continue
        : "${API_BASE:?set API_BASE to the commit to compare against}"
        [[ -d "$work/base" ]] || git worktree add --quiet --detach "$work/base" "$API_BASE"
        [[ -f "$work/base/$module/go.mod" ]] || { echo "== $module: new since $API_BASE, no API to compare"; continue; }
        echo "== $module: apidiff against $API_BASE"
        path="$(cd "$module" && GOWORK=off go list -m)"
        export_file="$work/api-${module//\//_}.export"
        (cd "$work/base/$module" && tool apidiff -m -w "$export_file" "$path")
        changes="$(cd "$module" && tool apidiff -m -incompatible "$export_file" "$path")"
        if [[ -n "$changes" ]]; then
          echo "$changes"
          echo "$module: incompatible API changes" >&2
          exit 1
        fi ;;
      *)
        echo "unknown step: $step" >&2
        exit 2 ;;
    esac
  done
done
