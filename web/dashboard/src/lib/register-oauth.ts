interface OAuthCancellationActions {
  onBusyChange: (busy: boolean) => void;
  onCancelled: () => void;
  onError: (message: string) => void;
}

export function createOAuthCancellation(cancelSession: (sessionID: string) => Promise<void>) {
  let cancelling = false;

  return async (sessionID: string, actions: OAuthCancellationActions) => {
    if (cancelling) {
      return;
    }

    cancelling = true;
    actions.onBusyChange(true);
    try {
      await cancelSession(sessionID);
      actions.onCancelled();
    } catch (error) {
      actions.onError(error instanceof Error ? error.message : "Failed to cancel OAuth authorization.");
    } finally {
      cancelling = false;
      actions.onBusyChange(false);
    }
  };
}
