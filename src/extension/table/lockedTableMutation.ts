import type { ConnectionManager } from "../connectionManager";
import { findUnverifiedTriggerVisibilityError } from "../dbDrivers/mysqlTriggerVisibility";
import type {
  IDBDriver,
  TableMutationTarget,
  TransactionOptions,
} from "../dbDrivers/types";
import { assertConnectionWritable } from "../utils/readOnlyGuards";

type UnverifiedTriggerVisibilityConfirmation = (
  tables: readonly string[],
) => Promise<boolean>;

let confirmUnverifiedTriggerVisibility:
  | UnverifiedTriggerVisibilityConfirmation
  | undefined;

export function setUnverifiedTriggerVisibilityConfirmation(
  confirm: UnverifiedTriggerVisibilityConfirmation | undefined,
): void {
  confirmUnverifiedTriggerVisibility = confirm;
}

export async function runLockedTableTransaction<TResult>(
  options: Pick<TransactionOptions, "lockedTableMutation" | "mutationTargets">,
  run: (
    options: Pick<
      TransactionOptions,
      "lockedTableMutation" | "mutationTargets"
    >,
  ) => Promise<TResult>,
): Promise<TResult> {
  try {
    return await run(options);
  } catch (error) {
    const locked = options.lockedTableMutation;
    const confirm = confirmUnverifiedTriggerVisibility;
    const unverified = findUnverifiedTriggerVisibilityError(error);
    if (!locked || !confirm || !unverified) throw error;
    if (!(await confirm(unverified.tables))) throw error;
    return run({
      ...options,
      lockedTableMutation: {
        ...locked,
        acceptUnverifiedTriggerVisibility: [...unverified.tables],
      },
    });
  }
}

export function assertDriverStillWritable(
  manager: ConnectionManager,
  driver: IDBDriver,
  connectionId: string,
  action: string,
): void {
  assertConnectionWritable(manager, connectionId, action);
  if (manager.getDriver(connectionId) !== driver) {
    throw new Error(
      "Connection changed during mutation preflight. Prepare the changes again before retrying.",
    );
  }
}

export function lockedTableMutationOptions(
  manager: ConnectionManager,
  driver: IDBDriver,
  connectionId: string,
  action: string,
  targets: readonly TableMutationTarget[],
): Pick<TransactionOptions, "lockedTableMutation" | "mutationTargets"> {
  if (!driver.usesLockedTableMutationChecks)
    return { mutationTargets: targets };
  return {
    mutationTargets: targets,
    lockedTableMutation: {
      targets,
      assertWritable: () =>
        assertDriverStillWritable(manager, driver, connectionId, action),
    },
  };
}
