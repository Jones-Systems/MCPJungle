import type { DashboardOAuthSessionResponse } from "./types";

interface OAuthCancellationActions {
  onBusyChange: (busy: boolean) => void;
  onCancelled: () => void;
  onTerminalStatus: (response: DashboardOAuthSessionResponse) => void | Promise<void>;
  onError: (message: string) => void;
}

export function createOAuthCancellation(
  cancelSession: (sessionID: string) => Promise<DashboardOAuthSessionResponse | undefined>,
) {
  let cancelling = false;

  return async (sessionID: string, actions: OAuthCancellationActions) => {
    if (cancelling) {
      return;
    }

    cancelling = true;
    actions.onBusyChange(true);
    try {
      const result = await cancelSession(sessionID);
      if (result) {
        await actions.onTerminalStatus(result);
      } else {
        actions.onCancelled();
      }
    } catch (error) {
      actions.onError(error instanceof Error ? error.message : "Failed to cancel OAuth authorization.");
    } finally {
      cancelling = false;
      actions.onBusyChange(false);
    }
  };
}
