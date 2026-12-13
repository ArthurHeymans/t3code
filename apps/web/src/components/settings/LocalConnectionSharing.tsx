import { T, useGT } from "gt-react";
import { useEffect, useState } from "react";
import {
  localSharingStatus,
  onLocalSharingChanged,
  setLocalSharing,
} from "../../connection/localSharing";
import { Button } from "../ui/button";
import { Switch } from "../ui/switch";

export function LocalConnectionSharing() {
  const gt = useGT();
  const [status, setStatus] = useState({
    available: false,
    enabled: false,
    serverEnabled: false,
    needsReenable: false,
    syncError: false,
  });
  const change = (enabled: boolean) => {
    setBusy(true);
    setError(null);
    void setLocalSharing(enabled)
      .then(() => localSharingStatus())
      .then(setStatus)
      .catch(() =>
        setError(
          gt`Could not update sharing. Reconnect to the local primary server with administrator permissions and retry.`,
        ),
      )
      .finally(() => setBusy(false));
  };
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- keeps the displayed grant in sync with the browser's external connection-sharing registry.
  useEffect(() => {
    let active = true;
    const refresh = () => {
      void localSharingStatus().then((next) => {
        if (active) setStatus(next);
      });
    };
    refresh();
    const unsubscribe = onLocalSharingChanged(refresh);
    return () => {
      active = false;
      unsubscribe();
    };
  }, []);
  return (
    <div className="space-y-2 rounded-lg border border-border/60 p-4">
      <div className="flex items-center justify-between gap-4">
        <span className="text-sm font-medium">
          <T>Share connections with local clients</T>
        </span>
        <Switch
          aria-label={gt`Share connections with local clients`}
          checked={status.enabled}
          disabled={!status.available || busy}
          onCheckedChange={change}
        />
      </div>
      <p className="text-xs text-muted-foreground">
        <T>
          Explicitly copy enabled bearer connections and their tokens to this local T3 server,
          encrypted at rest, for trusted local clients such as Emacs. Relay credentials and the
          primary connection are never shared. Switching this off clears the shared copy and
          disconnects local client attachments.
        </T>
      </p>
      {status.needsReenable && (
        <p className="text-xs text-muted-foreground">
          <T>
            This browser has no current sharing grant. Enable sharing again to replace the shared
            copy with this browser's connections.
          </T>
        </p>
      )}
      {status.available && status.serverEnabled && !status.enabled && (
        <Button variant="outline" size="sm" disabled={busy} onClick={() => change(false)}>
          <T>Clear shared copy</T>
        </Button>
      )}
      {!status.available && (
        <p className="text-xs text-muted-foreground">
          <T>
            Unavailable: connect to the primary server through localhost with administrator
            permissions. Remote, relay, and tunnel origins cannot share connections.
          </T>
        </p>
      )}
      {(error || status.syncError) && (
        <p className="text-xs text-destructive">
          {error ??
            gt`Sharing sync failed. Browser connections are still saved locally; reconnect or switch sharing off and retry.`}
        </p>
      )}
    </div>
  );
}
