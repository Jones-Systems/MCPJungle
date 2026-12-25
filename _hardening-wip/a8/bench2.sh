#!/usr/bin/env bash
# usage: bench.sh A|B|C ; cold build cache, warm module cache, compile+link only (-run ^$)
set -eu
S=/tmp/claude-0/s/405559445048/scratchpad; cd $S/wt/a8
c=$(mktemp -d $S/tmp-a8/gocache.XXXX); export GOCACHE=$c GOENV=off GOWORK=off GOTOOLCHAIN=local
t() { local s=$(date +%s.%N); "$@" >$S/tmp-a8/out.$V 2>&1 || echo "exit $?"; python3 -c "import sys,time;print('%6.1fs  %s'%(time.time()-float(sys.argv[1]),' '.join(sys.argv[2:])))" "$s" "$@"; }
V=$1; echo "== $V load $(cut -d' ' -f1-3 /proc/loadavg)"
case $V in
 A) export GOMAXPROCS=2; t go test -mod=readonly -count=1 -p=1 -parallel=1 -run '^$' ./... ;;
 B) t env GOMAXPROCS=4 go build -mod=readonly ./...; export GOMAXPROCS=2; t go test -mod=readonly -count=1 -p=1 -parallel=1 -run '^$' ./... ;;
 C) t env GOMAXPROCS=4 go test -mod=readonly -count=1 -p=4 -run '^$' ./... ;;
 E) t env GOMAXPROCS=4 go list -mod=readonly -export -test -deps ./...; export GOMAXPROCS=2; t go test -mod=readonly -count=1 -p=1 -parallel=1 -run "^$" ./... ;;
esac
echo "   end load $(cut -d' ' -f1-3 /proc/loadavg)"; times | tail -1; rm -rf "$c"
