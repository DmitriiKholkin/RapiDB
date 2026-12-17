import type { ConnectionManager } from "../../src/extension/connectionManager";
import type { ColumnTypeMeta } from "../../src/extension/dbDrivers/types";
import type {
  ApplyResult,
  RowUpdate,
} from "../../src/extension/table/tableDataContracts";
import {
  executePreparedApplyPlan,
  prepareApplyChangesPlan,
} from "../../src/extension/table/tableMutationExecution";
import type { TableMutationService } from "../../src/extension/table/tableMutationService";

type InsertPlans = Pick<
  TableMutationService,
  "prepareInsertRow" | "executePreparedInsertPlan"
>;
type DeletePlans = Pick<
  TableMutationService,
  "prepareDeleteRowsPlan" | "executePreparedDeletePlan"
>;

/** Prepares and executes an update plan the way the table panel does. */
export async function applyChangesTransactional(
  connectionManager: ConnectionManager,
  connectionId: string,
  database: string,
  schema: string,
  table: string,
  updates: RowUpdate[],
  columns: ColumnTypeMeta[],
): Promise<ApplyResult> {
  const prepared = prepareApplyChangesPlan(
    connectionManager,
    connectionId,
    database,
    schema,
    table,
    updates,
    columns,
  );
  if (!prepared.executable) {
    return prepared.result;
  }
  return executePreparedApplyPlan(connectionManager, prepared.plan);
}

/** Prepares and executes an insert plan. */
export async function insertTableRow(
  service: InsertPlans,
  connectionId: string,
  database: string,
  schema: string,
  table: string,
  values: Record<string, unknown>,
): Promise<void> {
  await service.executePreparedInsertPlan(
    await service.prepareInsertRow(
      connectionId,
      database,
      schema,
      table,
      values,
    ),
  );
}

/** Prepares and executes a delete plan; no rows means no plan and no write. */
export async function deleteTableRows(
  service: DeletePlans,
  connectionId: string,
  database: string,
  schema: string,
  table: string,
  primaryKeyValuesList: Record<string, unknown>[],
): Promise<void> {
  const plan = await service.prepareDeleteRowsPlan(
    connectionId,
    database,
    schema,
    table,
    primaryKeyValuesList,
  );
  if (plan) {
    await service.executePreparedDeletePlan(plan);
  }
}
