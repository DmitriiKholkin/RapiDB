import type { ConnectionManager } from "../connectionManager";
import type { IDBDriver } from "../dbDrivers/types";
import { ConnectionLossError } from "../utils/connectionLoss";
import { asSentence } from "../utils/errorHandling";

/** Why an export cannot go on with the connection it was started from. */
export function exportEndedError(
  connectionManager: Pick<
    ConnectionManager,
    "getConnectionLoss" | "getDriver" | "isConnected"
  >,
  connectionId: string,
  driver: IDBDriver | undefined,
  { started = true, panelClosed = false } = {},
): Error {
  const before = `before the export ${started ? "finished" : "started"}`;
  if (panelClosed) return new Error(`The table panel was closed ${before}.`);
  const current = connectionManager.getDriver(connectionId);
  if (
    current &&
    (current !== driver || connectionManager.isConnected(connectionId))
  )
    return new Error(
      started
        ? "Export connection changed. The export was stopped; retry using the current connection."
        : "The connection changed before the export started. Retry using the current connection.",
    );
  const loss = connectionManager.getConnectionLoss(connectionId);
  if (!loss) return new Error(`The connection was disconnected ${before}.`);
  // Already explained: a plain Error with a network code in it would be
  // explained once more when it is shown.
  return new ConnectionLossError(
    loss.summary,
    loss.detail && asSentence(loss.detail),
  );
}
