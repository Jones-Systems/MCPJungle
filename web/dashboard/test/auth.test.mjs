import assert from "node:assert/strict";
import test from "node:test";
import { createDashboardAPI } from "../src/lib/api.ts";
import { listenForOAuthReturn, relayOAuthReturn } from "../src/lib/oauth-return.ts";

test("development requests need no token or sign-in", async (t) => {
  const fetch = t.mock.method(globalThis, "fetch", async () => Response.json({ mode: "development" }));
  const signOut = t.mock.fn();
  const api = createDashboardAPI("", signOut);

  assert.equal((await api.overview()).mode, "development");
  assert.equal(api.signedIn, false);
  assert.equal(fetch.mock.calls[0].arguments[1].headers.Authorization, undefined);
  assert.equal(signOut.mock.callCount(), 0);
});

test("a 401 prompts for sign-in once, including during concurrent reads or a mutation", async (t) => {
  t.mock.method(globalThis, "fetch", async () => new Response(null, { status: 401 }));
  for (const token of ["", "expired"]) {
    const signOut = t.mock.fn();
    const api = createDashboardAPI(token, signOut);
    await Promise.all([
      assert.rejects(api.overview(), { status: 401 }),
      assert.rejects(api.deleteServer("one"), { status: 401 }),
    ]);
    assert.equal(signOut.mock.callCount(), 1);
  }
});

test("a non-admin credential gets a distinct sign-in error", async (t) => {
  t.mock.method(globalThis, "fetch", async () => new Response(null, { status: 403 }));
  await assert.rejects(createDashboardAPI("client").overview(), { status: 403 });
});

test("the bearer stays in same-origin headers for reads, writes and OAuth until sign-out", async (t) => {
  const fetch = t.mock.method(globalThis, "fetch", async () => Response.json({}));
  const signOut = t.mock.fn();
  const token = "fixture-admin";
  const api = createDashboardAPI(token, signOut);
  assert.equal(api.signedIn, true);
  await api.servers();
  await api.setServerEnabled("one", true);
  await api.getOAuthSession("a");
  await api.cancelOAuthSession("a");
  await api.completeOAuthSession("b", "code", "state");
  for (const { arguments: [path, init] } of fetch.mock.calls) {
    assert.ok(path.startsWith("/api/"));
    assert.equal(path.includes(token), false);
    assert.equal((init.body || "").includes(token), false);
    assert.equal(init.mode, "same-origin");
    assert.equal(init.redirect, "error");
    assert.equal(init.headers.Authorization, "Bearer " + token);
  }
  const [path, request] = fetch.mock.calls.at(-1).arguments;
  assert.equal(path, "/api/v0/upstream_oauth/sessions/b/complete");
  assert.deepEqual(JSON.parse(request.body), { code: "code", state: "state" });
  api.signOut();
  assert.equal(api.signedIn, false);
  await assert.rejects(api.servers(), { status: 401 });
  assert.equal(fetch.mock.callCount(), 5);
  assert.equal(signOut.mock.callCount(), 1);
});

test("only the matching tab receives an OAuth response, once", { timeout: 2000 }, async (t) => {
  const received = [];
  const returned = new Promise((resolve) => {
    t.after(listenForOAuthReturn("https://provider.example/authorize?state=ours", (code, state) => {
      received.push({ code, state });
      resolve();
    }));
  });
  assert.equal(relayOAuthReturn("?code=missing-state"), false);
  relayOAuthReturn("?state=other&code=unrelated");
  relayOAuthReturn("?state=ours&code=selected");
  relayOAuthReturn("?state=ours&code=duplicate");
  await returned;
  assert.deepEqual(received, [{ code: "selected", state: "ours" }]);
});
