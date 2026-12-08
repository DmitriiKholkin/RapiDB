import { classifyConnectionLoss } from "../utils/connectionLoss";
import { logger } from "../utils/logger";
import type { ConnectionLossListener, DriverSubscription } from "./types";

export class ConnectionLossSignal {
  private readonly listeners = new Set<ConnectionLossListener>();

  subscribe(listener: ConnectionLossListener): DriverSubscription {
    this.listeners.add(listener);
    return {
      dispose: () => {
        this.listeners.delete(listener);
      },
    };
  }

  report(error: unknown): void {
    for (const listener of [...this.listeners]) {
      try {
        listener(error);
      } catch (listenerError) {
        logger.error("Connection loss listener failed", listenerError);
      }
    }
  }

  reportIfLost(error: unknown): void {
    if (classifyConnectionLoss(error) !== undefined) this.report(error);
  }
}
