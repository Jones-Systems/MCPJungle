import assert from "node:assert/strict";
import test from "node:test";
import { api } from "../src/lib/api.ts";
import { createOAuthCancellation } from "../src/lib/register-oauth.ts";

test("modal dismissal waits for cancellation and ignores concurrent actions", async (t) => {
  const response = Promise.withResolvers();
  const fetch = t.mock.method(globalThis, "fetch", () => response.promise);
  const cancel = createOAuthCancellation(api.cancelOAuthSession);
  const events = [];
  const actions = {
    onBusyChange: (busy) => events.push(busy),
    onCancelled: () => events.push("closed"),
    onError: (message) => assert.fail(message),
  };

  const dismissal = cancel("pending-attempt", actions);
  await cancel("pending-attempt", { ...actions, onCancelled: () => events.push("restarted") });
  assert.deepEqual(events, [true]);
  assert.equal(fetch.mock.callCount(), 1);
  const [url, request] = fetch.mock.calls[0].arguments;
  assert.equal(url, "/api/dashboard/oauth/session/pending-attempt");
  assert.equal(request.method, "DELETE");

  response.resolve(new Response(null, { status: 204 }));
  await dismissal;
  assert.deepEqual(events, [true, "closed", false]);
});

test("a cancellation failure keeps the attempt available for retry", async (t) => {
  const fetch = t.mock.method(globalThis, "fetch", async () => new Response(null, { status: 204 }));
  fetch.mock.mockImplementationOnce(async () => Response.json({ error: "Cancellation failed" }, { status: 500 }));
  const cancel = createOAuthCancellation(api.cancelOAuthSession);
  const events = [];
  const actions = {
    onBusyChange: (busy) => events.push(busy),
    onCancelled: () => events.push("closed"),
    onError: (message) => events.push(message),
  };

  await cancel("pending-attempt", actions);
  assert.deepEqual(events, [true, "Cancellation failed", false]);
  await cancel("pending-attempt", actions);
  assert.deepEqual(events, [true, "Cancellation failed", false, true, "closed", false]);
  assert.equal(fetch.mock.callCount(), 2);
  assert.equal(fetch.mock.calls[0].arguments[0], fetch.mock.calls[1].arguments[0]);
});

test("a cancellation conflict recovers the completed attempt", async (t) => {
  const completed = { session_id: "completed-attempt", status: "completed", server_name: "example" };
  const fetch = t.mock.method(globalThis, "fetch", async () => Response.json(completed));
  fetch.mock.mockImplementationOnce(async () => Response.json({ error: "Already completed" }, { status: 409 }));
  const cancel = createOAuthCancellation(api.cancelOAuthSession);
  const events = [];

  await cancel(completed.session_id, {
    onBusyChange: (busy) => events.push(busy),
    onCancelled: () => assert.fail("Registration already completed"),
    onTerminalStatus: (status) => events.push(status),
    onError: (message) => assert.fail(message),
  });

  assert.deepEqual(events, [true, completed, false]);
  const path = `/api/dashboard/oauth/session/${completed.session_id}`;
  assert.deepEqual(fetch.mock.calls.map(({ arguments: [url, request] }) => [url, request.method ?? "GET"]), [
    [path, "DELETE"],
    [path, "GET"],
  ]);
});
