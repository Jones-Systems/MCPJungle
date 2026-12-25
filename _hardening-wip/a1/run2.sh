cd /tmp/claude-0/s/405559445048/scratchpad/wt/a1
f() { grep -a "_test.go\|^ *---\|^ok\|^FAIL\|panic:\|\.go:[0-9]*:[0-9]*:"; }
echo "== tombstones+delete stress ORIGINAL"; go test -overlay /tmp/claude-0/s/405559445048/scratchpad/tmp-a1/overlay.json ./internal/service/mcp/ -run 'TestStressTombstones|TestStressDeleteCancel' -count=1 -v 2>&1 | f
echo "== tombstones+delete stress PATCHED"; go test ./internal/service/mcp/ -run 'TestStressTombstones|TestStressDeleteCancel' -count=1 -v 2>&1 | f
echo "== client race test, original client"; go test -overlay /tmp/claude-0/s/405559445048/scratchpad/tmp-a1/ov_racetest.json ./internal/service/mcp/ -run 'RacingCleanExit' -count=1 -v 2>&1 | f
echo "== client race test, patched client"; go test -overlay /tmp/claude-0/s/405559445048/scratchpad/tmp-a1/ov_client.json ./internal/service/mcp/ -run 'RacingCleanExit' -count=1 -v 2>&1 | f
echo "== register stress original client"; go test ./internal/service/mcp/ -run 'TestStressRegisterCancel' -count=2 -v 2>&1 | f
echo "== register stress patched client"; go test -overlay /tmp/claude-0/s/405559445048/scratchpad/tmp-a1/ov_client.json ./internal/service/mcp/ -run 'TestStressRegisterCancel' -count=2 -v 2>&1 | f
