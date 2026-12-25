#!/usr/bin/env bash
set -euo pipefail
mode="${1:-go}"
case "$mode" in
  go|shell) ;;
  *) printf 'Usage: %s [go|shell]\n' "$0" >&2; exit 2 ;;
esac
test_root="$(mktemp -d "$RUNNER_TEMP/mcpjungle-tests.XXXXXX")"
dashboard_output="$PWD/internal/dashboardui/dist"
dashboard_created=0
cleanup() {
  test_status=$?
  trap - EXIT
  if [ "$dashboard_created" -eq 1 ]; then
    if ! rm -rf -- "$dashboard_output"; then
      if [ "$test_status" -eq 0 ]; then test_status=1; fi
    fi
  fi
  if [ -d "$test_root/modules" ]; then
    if ! chmod -R u+w "$test_root/modules"; then
      if [ "$test_status" -eq 0 ]; then test_status=1; fi
    fi
  fi
  if ! rm -rf -- "$test_root"; then
    if [ "$test_status" -eq 0 ]; then test_status=1; fi
  fi
  exit "$test_status"
}
trap cleanup EXIT
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM
mkdir -p "$test_root/tmp" "$test_root/modules" "$test_root/build" "$test_root/gopath"
export TMPDIR="$test_root/tmp"
export GOMODCACHE="$test_root/modules"
export GOCACHE="$test_root/build"
export GOPATH="$test_root/gopath"
export GOENV=off GOWORK=off GOTOOLCHAIN=local GOMAXPROCS=2
export OTEL_SDK_DISABLED=true OTEL_ENABLED=false
mkdir -p "$test_root/web" "$test_root/assets"
cp -R web/dashboard "$test_root/web/dashboard"
cp assets/logo.png "$test_root/assets/logo.png"
export npm_config_cache="$test_root/npm"
npm ci --prefix "$test_root/web/dashboard"
npm run build --prefix "$test_root/web/dashboard"
if [ -e "$dashboard_output" ]; then
  printf 'Refusing to replace existing %s; remove it first\n' "$dashboard_output" >&2
  exit 1
fi
dashboard_created=1
mkdir -p "$dashboard_output"
cp -R "$test_root/web/dashboard/dist/." "$dashboard_output/"
if [ "$mode" = go ]; then
  # Compile on every core first; the packages still run one at a time below,
  # and go test reports any compile error.
  env -u GOMAXPROCS go list -mod=readonly -export -test -deps ./... >/dev/null || true
  # Keep this below the job limit so that a hung test prints its goroutines.
  go test -mod=readonly -count=1 -p=1 -parallel=1 -timeout=2m ./...
else
  mkdir -p "$test_root/integration" "$test_root/integration-home"
  git archive HEAD | tar -x -C "$test_root/integration"
  mkdir -p "$test_root/integration/internal/dashboardui/dist"
  cp -R "$dashboard_output/." "$test_root/integration/internal/dashboardui/dist/"
  env HOME="$test_root/integration-home" npm_config_cache="$test_root/npm" \
    timeout --signal=TERM --kill-after=10s 6m \
    bash "$test_root/integration/scripts/test-mcpjungle.sh"
fi
