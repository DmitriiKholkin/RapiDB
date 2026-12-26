import type { ConnectionManager } from "../connectionManager";
import type { IDBDriver } from "../dbDrivers/types";
import { asSentence } from "../utils/errorHandling";

/** Why an export cannot go on with the connection it was started from. */
export function exportEndedReason(
  connectionManager: Pick<
    ConnectionManager,
    "getConnectionLoss" | "getDriver" | "isConnected"
  >,
  connectionId: string,
  driver: IDBDriver | undefined,
  { started = true, panelClosed = false } = {},
): string {
  const before = `before the export ${started ? "finished" : "started"}`;
  if (panelClosed) return `The table panel was closed ${before}.`;
  const current = connectionManager.getDriver(connectionId);
  if (
    current &&
    (current !== driver || connectionManager.isConnected(connectionId))
  )
    return started
      ? "Export connection changed. The export was stopped; retry using the current connection."
      : "The connection changed before the export started. Retry using the current connection.";
  const loss = connectionManager.getConnectionLoss(connectionId);
  if (!loss) return `The connection was disconnected ${before}.`;
  return loss.detail
    ? `${loss.summary} Details: ${asSentence(loss.detail)}`
    : loss.summary;
}
