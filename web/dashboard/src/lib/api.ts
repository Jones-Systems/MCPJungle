import type {
  DashboardCreateToolGroupInput,
  DashboardDiagnosticsResponse,
  DashboardOAuthSessionResponse,
  DashboardOverviewResponse,
  DashboardPromptsResponse,
  DashboardRegisterServerInput,
  DashboardRegisterServerResponse,
  DashboardResourcesResponse,
  DashboardServersResponse,
  DashboardToolGroupsResponse,
  DashboardToolsResponse,
} from "./types";

export class DashboardAPIError extends Error {
  readonly status: number;

  constructor(message: string, status: number) {
    super(message);
    this.name = "DashboardAPIError";
    this.status = status;
  }
}

// A client belongs to one mounted dashboard. Signing out invalidates it even
// for callbacks that finish after a different user has signed in.
export function createDashboardAPI(token = "", onSignOut?: () => void) {
  let closed = false;

  function signOut() {
    if (!closed) {
      closed = true;
      token = "";
      onSignOut?.();
    }
  }

  async function requestJSON<T>(path: string, init?: RequestInit): Promise<T> {
    if (closed) {
      throw new DashboardAPIError("Signed out", 401);
    }
    const response = await fetch(path, {
      ...init,
      mode: "same-origin",
      redirect: "error",
      cache: "no-store",
      headers: {
        Accept: "application/json",
        ...(init?.headers ?? {}),
        ...(token ? { Authorization: `Bearer ${token}` } : {}),
      },
    });
    if (response.status === 401) {
      signOut();
      throw new DashboardAPIError("An admin access token is required.", 401);
    }
    if (!response.ok) {
      let message = `Request failed: ${response.status}`;
      try {
        const payload = (await response.json()) as { error?: string };
        if (payload.error) {
          message = payload.error;
        }
      } catch {
        // keep the fallback message
      }
      throw new DashboardAPIError(message, response.status);
    }
    if (response.status === 204) {
      return undefined as T;
    }
    return (await response.json()) as T;
  }

  const api = {
    signOut,
    get signedIn() {
      return Boolean(token);
    },
    overview: () => requestJSON<DashboardOverviewResponse>("/api/dashboard/overview"),
    servers: () => requestJSON<DashboardServersResponse>("/api/dashboard/servers"),
    tools: () => requestJSON<DashboardToolsResponse>("/api/dashboard/tools"),
    toolGroups: () => requestJSON<DashboardToolGroupsResponse>("/api/dashboard/tool-groups"),
    prompts: () => requestJSON<DashboardPromptsResponse>("/api/dashboard/prompts"),
    resources: () => requestJSON<DashboardResourcesResponse>("/api/dashboard/resources"),
    diagnostics: () => requestJSON<DashboardDiagnosticsResponse>("/api/dashboard/diagnostics"),
    registerServer: (body: DashboardRegisterServerInput) =>
      requestJSON<DashboardRegisterServerResponse>("/api/dashboard/servers", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(body),
      }),
    getOAuthSession: (sessionID: string, signal?: AbortSignal) =>
      requestJSON<DashboardOAuthSessionResponse>(`/api/dashboard/oauth/session/${encodeURIComponent(sessionID)}`, { signal }),
    completeOAuthSession: (sessionID: string, code: string, state: string) =>
      requestJSON(`/api/v0/upstream_oauth/sessions/${encodeURIComponent(sessionID)}/complete`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ code, state }),
      }),
    cancelOAuthSession: async (sessionID: string): Promise<DashboardOAuthSessionResponse | undefined> => {
      try {
        await requestJSON<void>(`/api/dashboard/oauth/session/${encodeURIComponent(sessionID)}`, { method: "DELETE" });
      } catch (error) {
        if (!(error instanceof DashboardAPIError) || error.status !== 409) {
          throw error;
        }
        const result = await api.getOAuthSession(sessionID);
        if (result.status === "pending") {
          throw error;
        }
        return result;
      }
    },
    createToolGroup: (body: DashboardCreateToolGroupInput) =>
      requestJSON("/api/dashboard/tool-groups", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(body),
      }),
    deleteToolGroup: (name: string) =>
      requestJSON(`/api/dashboard/tool-groups/${encodeURIComponent(name)}`, {
        method: "DELETE",
      }),
    deleteServer: (name: string) =>
      requestJSON(`/api/dashboard/servers/${encodeURIComponent(name)}`, {
        method: "DELETE",
      }),
    setServerEnabled: (name: string, enabled: boolean) =>
      requestJSON(`/api/dashboard/servers/${encodeURIComponent(name)}/enabled`, {
        method: "PATCH",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ enabled }),
      }),
    setToolEnabled: (name: string, enabled: boolean) =>
      requestJSON("/api/dashboard/tools/enabled", {
        method: "PATCH",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ name, enabled }),
      }),
    setPromptEnabled: (name: string, enabled: boolean) =>
      requestJSON("/api/dashboard/prompts/enabled", {
        method: "PATCH",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ name, enabled }),
      }),
  };

  return api;
}

export type DashboardAPI = ReturnType<typeof createDashboardAPI>;
export const api = createDashboardAPI();
