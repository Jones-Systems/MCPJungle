# Hardening sweep status: PAUSED, unfinished

Task `cloud-017347c7`, group `mcpjungle`. Paused by M Jones on 2026-12-25 at about 08:01 UTC, during the first of up to five sweeps.

**Nothing on this branch is ready to merge.** It holds unfinished work, saved as it was. No pull request has been opened. The base is `main` at `b30bcf6`.

- Effort: `xhigh` for the coordinator and for all nine subagents (a1 to a9).
- All nine subagents have stopped. A usage limit ended them just as the pause arrived, so the coordinator wrote this file from their partial reports, diffs and logs.
- The planned check, where a different agent tries to disprove each important finding, had only just started and has no results. "Also reproduced by" below means another agent found or reproduced the same thing while working separately.

## What is on the branch

One commit per subagent, applied in the order a6, a3, a4, a5, a7, a1, a2, a8, a9. Probes, logs and partial reports are in `_hardening-wip/`, which Go tooling ignores because of the leading underscore. Remove that folder and this file before any pull request.

State of the combined tree, checked once after the pause:

| Check | Result |
| --- | --- |
| `go vet ./...` | clean |
| `internal/service/mcp`, `internal/api`, `internal/db`, `internal/service/toolgroup` | pass |
| `cmd` | 2 failures, below |
| `internal/e2e`, `-race`, macOS, shell integration | not run on the combined tree |

The `cmd` failures:

1. `TestStartShutdownFailedDrainClosesOtherSessions` (new, from a6). It triggers a cleanup failure through the bug in finding 2, which a1's change fixes, so the test needs another trigger.
2. `TestResolveTargetDirForExport/invalid_permissions...`. It was failing before the sweep, because the container runs as root.

## Findings

Severity is the finder's estimate. Fix states: **prototype, tested** means a new test failed before the change and passed after it, in that agent's own worktree. **Prototype** means the code exists but that proof is incomplete.

### High

1. **One slow or hung backend stalls the whole gateway.** `internal/service/mcp/session_result.go`, `getSession`, holds the single gateway-wide registration gate while it starts and initializes a backend.
   - Evidence: 16 parallel callers and a 20 ms HTTP initialize gave 721 calls/s at upstream `12648be` and 47 calls/s here. With 100 ms stdio startup it was 67 against 9 calls/s. During a hung launch, unrelated calls wait, `/capabilities` answers `registration_contract: 0`, and resolve and register time out.
   - Found by a2. Also reproduced by a3, a4 and a5.
   - Fix: prototype (a2). Launches run outside the gate, are tracked per name, and are cancelled and drained by resolve, delete and shutdown. Measured after: 708 calls/s, and unrelated calls 0 to 12 ms. The new tests pass; the runs against the original code were still queued.
   - The same change stops a late failure on an old shared session from closing its replacement (`InvalidateSession` closes by name). The gate had been hiding this upstream bug, so the two must ship together.
2. **An ordinary delete can lock a server name for good.** `registration_lifecycle.go`, `closeRegistrationSession`, treats any `exec.ExitError` as failed cleanup, although the process has exited and been reaped.
   - Evidence, with the real binary: a stateful server that exits 1 when its input closes, or needs SIGTERM, makes DELETE return 500. The row stays `cleanup_pending`, and every later delete fails, even after a restart.
   - Found by a6. Also reproduced by a1 and a5.
   - Fix: prototype (a1), with tests. a5's alternative is `_hardening-wip/a5/a5-session-close.patch`; use one of them.
3. **Cancelling a registration can lock its name for good.** `Cmd.Wait` returns the context error when a child exits cleanly during cancellation, and `registration_client.go` counts that as failed cleanup.
   - Evidence (a5): 13 of 150 cancels during initialize, 47 of 150 during tools/list, and 30 of 100 resolves during discovery. a1 measured 3 of 111 with random cancel times.
   - Fix: prototype, tested (a5, in `util.go`). After: 0 of 150, 0 of 150, 0 of 100. a1 has an alternative in `_hardening-wip/a1/registration_client_alternative.go`; use one of them.
4. **After a clean stop, the main SQLite file can be nearly empty.** `cmd/start.go` never closes the database, so the data stays in `mcpjungle.db-wal`.
   - Evidence (a6): `mcpjungle.db` was 4096 bytes with no tables. Copying, renaming or moving only that file loses every registration, and an older backup copied over it is silently ignored. Upstream leaves one complete file.
   - Fix: prototype, tested (a6). It closes the database after the drain and before the writer guard is released.

### Medium

5. **Concurrent writes fail at once with "database is locked".** `internal/db/db.go` uses deferred transactions, and SQLite ignores `busy_timeout` when one goes from reading to writing.
   - Evidence (a6): with one deliberately heavy writer, 53 of 150 managed deletes failed, and those names stayed blocked after a restart. a1 saw the same immediate error. Realistic write rates have not been checked.
   - Fix: prototype, tested (a6, `_txlock=immediate`). After: 150 of 150 with 1 and with 4 writers. Cost: tool-call latency and startup unchanged within noise; with 4 writers, write p99 went from 21 to 35 ms.
6. **One damaged registration row stops the gateway from starting.** `reconcileRegistrations` returns an error if a row's server is missing or its name is in use again, for example after a downgrade and upgrade.
   - Found by a6. Also reproduced by a1. Fix: prototype (a1), with tests. It isolates only that name. A changed definition still stops startup, and the error now names the server.
7. **A delete cancelled at commit is recorded as failed cleanup.** The commit reports `sql.ErrTxDone` instead of the context error.
   - Evidence (a1): 8 of about 286 cancelled deletes. Fix: prototype (a1), with a test.
8. **An interrupted ordinary registration leaves an enabled server with no tools**, and every retry fails because the name exists. `server.go`, `registerMcpServer`. This is a regression from upstream.
   - Found by a4. Fix: prototype, tested (a4).
9. **`register --force` on a managed name deletes the server, then fails.** `internal/api/mcp_servers.go`. The name can never be used again.
   - Found by a3 and a9. Fix: prototype, tested (a3). It answers 409 before deleting anything.
10. **Tool-group updates run under the same gate and reload every group for each added tool.** `internal/service/toolgroup/toolgroup.go`.
    - Evidence (a7), worst delay to an unrelated call while adding a 20-tool server: 390 ms with 20 servers and 2.2 s with 50, against 4 to 9 ms upstream.
    - Fix: prototype, tested (a7). After: about 12 ms.
11. **After a failed cleanup, shutdown leaves other backend processes running**, and it can return while a worker is still alive.
    - Found by a6 and a1. Fixes: prototypes in `cmd/start.go` (a6) and `ShutdownRegistrations` (a1). a6's test needs the change described above.
12. **Listing tools runs one query per server.** `registration_readiness.go`.
    - Evidence (a7): 201 queries for 200 servers. Fix: prototype, tested (a7), with one query: 10.5 to 2.35 ms at 200 servers. It shows no tools if the query fails.
13. **SSE backends ignore `MCP_SERVER_INIT_REQ_TIMEOUT_SEC`, and a stateful SSE session ends with the request that created it**, so every second call fails.
    - Found by a5 and a2. Fix: patch only, not applied: `_hardening-wip/a5/a5-sse.patch`. a5's log shows the package passing with it in a separate copy.
14. **The nightly shell check passes when its tool call fails.** `scripts/test-mcpjungle.sh` discards the output, and the CLI exits 0 on tool errors.
    - Evidence (a8): the context7 call failed in five nightly logs between 2026-11-06 and 2026-12-24, and all five runs were green.
    - Fix: prototype (a8). It has not been run against the live service.
15. **Force re-registration removes the old server before waiting for the create slot**, so a long wait can lose it. Found by a4. Not fixed.

### Low

16. Prompts and resources of retired or quarantined names are still listed. a4 fixes restart and REST listing (tested). Live lists need `_hardening-wip/a7/unpublish.patch`, which is not applied.
17. Conflicts return 409 on some routes and 500 on others. Prototype, tested (a3). Before shipping, check how the stdio adapter treats a 409 from DELETE.
18. NUL in a command, argument or variable, or `=` in a variable name, uses up the server name. Prototype, tested (a3). This adds a rule the contract does not list.
19. Every start rewrites all retired names: about 516 ms for 5000. Found by a7. Prototype (a1).
20. Every lock error is reported as "already has a writer", without the file path. Prototype (a6).
21. Invalid input waits for the create slot. Prototype, tested (a4).
22. An interrupted initialize blames the configured timeout. Prototype (a5), with a test.
23. A client leaving during prompts/list keeps the tools but silently loses prompts and resources. Found by a4. Not fixed.
24. Closing a slow stateful session holds the gate: an unrelated call waited 1.8 s. Found by a2. Not fixed.
25. One caller's cancel closes a stateful session that other callers share. Found by a2, upstream behaviour. Not fixed.
26. `qualification/eof_harness.py` can wait 60 s for a response it has already received, and can fail without writing a receipt. Prototype (a8), tested with fake adapters only.
27. `tests/check-groups.toml` omits `registration_restart_pending_test.go`. Fixed (a8).
28. The macOS path filter misses `pkg/**` and `client/**`. Prototype (a8).
29. Two quick merges cancel the first `main` CI run, although AGENTS.md says only superseded PR runs are cancelled. Prototype (a8).
30. CI never compiles code behind the `qualification` build tag. Found by a8. Not fixed.
31. Docs: the quickstart and Docker pages download upstream's compose file instead of this fork's; the install steps deliver upstream builds, whose defaults differ; the fork ledger misdescribes the CI workflows. Prototype (a9).

### CI speed (a8)

- `Go tests (Linux)` took 154 to 204 s in four successful runs, against a 360 s job limit. About 144 s of one 187 s run was compiling on a limited number of cores.
- Compiling on all cores first took 107.6 s against 144.1 s on the shared machine. The full new script took 128 s; the matching run of the old script was stopped by the pause.
- `go test -timeout=5m` cannot fire before the 6 minute job limit, so a hang gives no goroutine dump. The prototype uses 2 minutes.

### Gaps in our own tests (a9)

These deliberate breakages were not caught by any test: the publish fence, a failed worker not fencing its name, four forms of losing a cleanup failure, the proxy tool filter, readiness checks in `GetTool` and `GetToolInstance`, tool and server toggles on retired names, cancelling a fenced worker, tools/list paging and duplicate names, OAuth cleanup on retirement, the busy timeout and `synchronous` settings, the writer guard's use at startup, the admin requirement on the contract routes, and request cancellation in two API handlers. The full list is `_hardening-wip/a9/results.txt`.

a9 wrote `registration_guarantee_test.go` and `registration_authorization_test.go` for the most important ones. Both pass on the combined tree. They have not been run against the breakages they are meant to catch.

## What each subagent was doing when it stopped

| Agent | Area | Last activity |
| --- | --- | --- |
| a1 | registration state machine | Stress runs comparing original and patched code. Tests written. |
| a2 | call path and sessions | Running its new tests against the original code. No `-race` run yet. |
| a3 | input and HTTP contract | First pass complete. Had just started trying to disprove findings 4 and 5; no result. |
| a4 | ordinary servers | Rerunning its tests; an OAuth probe (`_hardening-wip/a4/`) was not concluded. |
| a5 | launching and closing backends | Probes finished; was writing its report. |
| a6 | startup, shutdown, storage | Prototypes and cost measurements finished. |
| a7 | query and catalog speed | Before-and-after runs and restart-consistency probes were queued. |
| a8 | CI and scripts | Timing the old CI script for comparison. |
| a9 | docs and test quality | Third batch of deliberate breakages, and the last part of a 10x `-race` run. The other parts passed. |

## Next steps after resuming

1. Fix the trigger in a6's shutdown test. Choose one fix each for findings 2 and 3, and drop the alternative.
2. Have a different agent try to disprove findings 1 to 11, starting with 1, 4 and 5. For 1, test that nothing launches or publishes after a terminal answer.
3. Finish the missing before-and-after proof for a1, a2 and a7, then run `-race` and `internal/e2e` on the combined tree.
4. Decide on findings 13, 15, 16, 23 and 24.
5. Regroup into at most three independent pull requests from `main`, on `cloud/harden-20261225-mcpjungle-<topic>` branches:
   - isolation and speed: 1, 10, 12, and 13 if accepted
   - cleanup and storage: 2 to 9, 11, 16 to 22
   - CI, scripts and docs: 14, 26 to 31, and CI speed

   The first two both change `registration_lifecycle.go`, so check that each merges without the other.
6. Run the second sweep on areas not covered yet: Postgres, real macOS behaviour, HTTP and SSE backends under load, and network file systems.
