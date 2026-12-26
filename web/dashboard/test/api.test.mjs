import assert from "node:assert/strict";
import test from "node:test";
import { api } from "../src/lib/api.ts";

test("cancels only the selected OAuth attempt", async (t) => {
  const fetch = t.mock.method(globalThis, "fetch", async () => new Response(null, { status: 204 }));

  assert.equal(await api.cancelOAuthSession("stateful-1"), undefined);

  assert.equal(fetch.mock.callCount(), 1);
  const [url, request] = fetch.mock.calls[0].arguments;
  assert.equal(url, "/api/dashboard/oauth/session/stateful-1");
  assert.equal(request.method, "DELETE");
});

test("preserves the HTTP status and message of a failed OAuth cancellation", async (t) => {
  t.mock.method(globalThis, "fetch", async () => Response.json({ error: "Cancellation failed" }, { status: 500 }));

  await assert.rejects(api.cancelOAuthSession("stateful-1"), { message: "Cancellation failed", status: 500 });
});

for (const { toggle, path, name, enabled } of [
  {
    toggle: api.setToolEnabled,
    path: "/api/dashboard/tools/enabled",
    name: "github__repo/create_issue",
    enabled: true,
  },
  {
    toggle: api.setPromptEnabled,
    path: "/api/dashboard/prompts/enabled",
    name: "github__review/pull_request",
    enabled: false,
  },
]) {
  test(`sends ${name} in the toggle request body`, async (t) => {
    const fetch = t.mock.method(globalThis, "fetch", async () => new Response(null, { status: 204 }));

    await toggle(name, enabled);

    assert.equal(fetch.mock.callCount(), 1);
    const [url, request] = fetch.mock.calls[0].arguments;
    assert.equal(url, path);
    assert.equal(request.method, "PATCH");
    assert.equal(request.headers["Content-Type"], "application/json");
    assert.deepEqual(JSON.parse(request.body), { name, enabled });
  });
}
