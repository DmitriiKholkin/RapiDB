import type { ConnectionManager } from "./connectionManager";
import type { SQLiteAttachmentTarget } from "./dbDrivers/sqliteAttachmentTarget";
import type {
  ColumnTypeMeta,
  DriverTableExportChunk,
  FilterExpression,
} from "./dbDrivers/types";
import type {
  PreparedDeletePlan,
  PreparedInsertPlan,
  SortConfig,
  TablePage,
  TablePageReadOptions,
} from "./table/tableDataContracts";
import { TableMutationService } from "./table/tableMutationService";
import { TableReadService } from "./table/tableReadService";

export type {
  PreparedApplyPlan,
  PreparedDeletePlan,
  PreparedInsertPlan,
  SortConfig,
} from "./table/tableDataContracts";
export {
  applyChangesTransactional,
  executeAtomicSqlApplyPlan,
  executePreparedApplyPlan,
  prepareApplyChangesPlan,
} from "./table/tableMutationExecution";

type ReadArgs<K extends keyof TableReadService> = Parameters<
  TableReadService[K]
>;
type MutationArgs<K extends keyof TableMutationService> = Parameters<
  TableMutationService[K]
>;

export class TableDataService {
  private readonly readService: TableReadService;
  private readonly mutationService: TableMutationService;
  constructor(connectionManager: ConnectionManager) {
    this.readService = new TableReadService(connectionManager);
    this.mutationService = new TableMutationService(
      connectionManager,
      this.readService,
    );
  }
  bindSQLiteAttachmentTarget(target: SQLiteAttachmentTarget): void {
    this.readService.bindSQLiteAttachmentTarget(target);
  }
  clearForConnection(connectionId: string): void {
    this.readService.clearForConnection(connectionId);
  }
  getColumns(
    connectionId: string,
    database: string,
    schema: string,
    table: string,
  ): Promise<ColumnTypeMeta[]> {
    return this.readService.getColumns(connectionId, database, schema, table);
  }
  getPage(
    connectionId: string,
    database: string,
    schema: string,
    table: string,
    page: number,
    pageSize: number,
    filters: FilterExpression[],
    sort: SortConfig | null = null,
    options: Omit<TablePageReadOptions, "assertExportSession"> = {},
  ): Promise<TablePage> {
    return this.readService.getPage(
      connectionId,
      database,
      schema,
      table,
      page,
      pageSize,
      filters,
      sort,
      { ...options, assertExportSession: undefined },
    );
  }
  getPageChunks(
    ...args: ReadArgs<"getPageChunks">
  ): AsyncGenerator<DriverTableExportChunk> {
    return this.readService.getPageChunks(...args);
  }
  updateRow(...args: MutationArgs<"updateRow">): Promise<void> {
    return this.mutationService.updateRow(...args);
  }
  insertRow(...args: MutationArgs<"insertRow">): Promise<void> {
    return this.mutationService.insertRow(...args);
  }
  prepareInsertRow(
    ...args: MutationArgs<"prepareInsertRow">
  ): Promise<PreparedInsertPlan> {
    return this.mutationService.prepareInsertRow(...args);
  }
  executePreparedInsertPlan(plan: PreparedInsertPlan): Promise<void> {
    return this.mutationService.executePreparedInsertPlan(plan);
  }
  prepareDeleteRowsPlan(
    ...args: MutationArgs<"prepareDeleteRowsPlan">
  ): Promise<PreparedDeletePlan | null> {
    return this.mutationService.prepareDeleteRowsPlan(...args);
  }
  executePreparedDeletePlan(plan: PreparedDeletePlan): Promise<void> {
    return this.mutationService.executePreparedDeletePlan(plan);
  }
  deleteRows(...args: MutationArgs<"deleteRows">): Promise<void> {
    return this.mutationService.deleteRows(...args);
  }
  exportAll(
    ...args: ReadArgs<"exportAll">
  ): AsyncGenerator<DriverTableExportChunk> {
    return this.readService.exportAll(...args);
  }
}
