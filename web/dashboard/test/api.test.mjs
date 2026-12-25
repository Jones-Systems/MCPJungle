import assert from "node:assert/strict";
import test from "node:test";
import { api } from "../src/lib/api.ts";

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
