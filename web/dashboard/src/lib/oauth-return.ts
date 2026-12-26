// The provider opens a separate tab with noopener. Only the dashboard that
// started this state listens for the code. The admin token never leaves it.
export function relayOAuthReturn(search: string) {
  const params = new URLSearchParams(search);
  const state = params.get("state");
  const code = params.get("code");
  if (!state || (!code && !params.has("error"))) return false;

  const channel = new BroadcastChannel(`mcpjungle-oauth:${state}`);
  channel.postMessage(params.has("error") ? null : code);
  channel.close();
  return true;
}

export function listenForOAuthReturn(
  authorizationURL: string,
  onReturn: (code: string | null, state: string) => void,
) {
  const state = new URL(authorizationURL).searchParams.get("state");
  if (!state) throw new Error("The authorization request is missing its state.");
  const channel = new BroadcastChannel(`mcpjungle-oauth:${state}`);
  channel.onmessage = ({ data }) => {
    if (data !== null && typeof data !== "string") return;
    channel.close();
    onReturn(data, state);
  };
  return () => channel.close();
}
