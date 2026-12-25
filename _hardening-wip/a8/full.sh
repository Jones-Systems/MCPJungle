#!/usr/bin/env bash
# full.sh DIR : run ci-owner-tests.sh go with timestamps, root without DAC override so permission tests behave as on CI
S=/tmp/claude-0/s/405559445048/scratchpad/tmp-a8; cd $S/run/$1; export RUNNER_TEMP=$S/rt
echo "load $(cut -d' ' -f1-3 /proc/loadavg)"; s=$(date +%s)
setpriv --bounding-set=-dac_override,-dac_read_search --inh-caps=-dac_override,-dac_read_search bash scripts/ci-owner-tests.sh go 2>&1 | while IFS= read -r l; do printf '%4d %s\n' $(( $(date +%s)-s )) "$l"; done; echo "exit ${PIPESTATUS[0]} total $(( $(date +%s)-s ))s load $(cut -d' ' -f1-3 /proc/loadavg)"
ls -A $S/rt $S/run/$1/internal/dashboardui
