import { randomUUID } from "node:crypto";
import type {
  ApplyResultPayload,
  DeleteResultPayload,
  TableMutationPreviewPayload,
} from "../../shared/webviewContracts";
import type { ConnectionManager } from "../connectionManager";
import {
  buildDeleteResult,
  DeleteExecutionError,
  getDeleteEvidence,
} from "../dbDrivers/deleteOutcomes";
import { isMutationNotExecutedError } from "../dbDrivers/mutationExecutionState";
import {
  isPostgresStatementRejectedAndRolledBack,
  isPostgresStatementRejection,
} from "../dbDrivers/postgresStatementRejection";
import { TransactionVerificationError } from "../dbDrivers/transactionVerification";
import type {
  PreparedApplyPlan,
  PreparedDeletePlan,
  PreparedInsertPlan,
} from "../table/tableDataContracts";
import {
  executeAtomicSqlApplyPlan,
  executePreparedApplyPlan,
} from "../table/tableMutationExecution";
import type { TableMutationService } from "../table/tableMutationService";
import { normalizeUnknownError } from "../utils/errorHandling";
import { formatMutationPreviewSql } from "../utils/mutationPreview";

const MAX_PENDING_MUTATION_PREVIEWS = 50;
const MAX_EXECUTED_OPERATION_IDS = 1000;

function resolvePreviewContentType(
  editorPresentation:
    | import("../../shared/webviewContracts").QueryEditorPresentation
    | undefined,
): "application/sql" | "application/json" | "text/plain" {
  switch (editorPresentation?.editorLanguage) {
    case "json":
      return "application/json";
    case "sql":
      return "application/sql";
    default:
      return "text/plain";
  }
}

type PendingTableMutationPreview =
  | {
      operationId: string;
      kind: "applyChanges";
      plan: {
        apply: PreparedApplyPlan | null;
        applyResultWhenEmpty: ApplyResultPayload | null;
        inserts: PreparedInsertPlan[];
      };
    }
  | {
      operationId: string;
      kind: "insertRow";
      plan: PreparedInsertPlan;
    }
  | {
      operationId: string;
      kind: "deleteRows";
      plan: PreparedDeletePlan;
    };

type MutationPreviewExecutionResult =
  | { type: "deleteResult"; payload: DeleteResultPayload }
  | {
      type: "applyResult";
      payload: ApplyResultPayload;
    }
  | {
      type: "insertResult";
      payload: {
        operationId: string;
        success: boolean;
        error?: string;
        changesPossible?: boolean;
        outcomeUnknown?: boolean;
      };
    };

interface TableMutationPreviewControllerOptions {
  connectionId: string;
  tableName: string;
  connectionManager: ConnectionManager;
  mutations: Pick<
    TableMutationService,
    "executePreparedInsertPlan" | "executePreparedDeletePlan"
  >;
  notifyWarning: (message: string) => void;
}

export class TableMutationPreviewController {
  private readonly executedOperationIds = new Set<string>();
  private readonly pendingMutationPreviews = new Map<
    string,
    PendingTableMutationPreview
  >();

  private readonly connectionId: string;
  private readonly tableName: string;
  private readonly connectionManager: ConnectionManager;
  private readonly mutations: Pick<
    TableMutationService,
    "executePreparedInsertPlan" | "executePreparedDeletePlan"
  >;
  private readonly notifyWarning: (message: string) => void;

  constructor(options: TableMutationPreviewControllerOptions) {
    this.connectionId = options.connectionId;
    this.tableName = options.tableName;
    this.connectionManager = options.connectionManager;
    this.mutations = options.mutations;
    this.notifyWarning = options.notifyWarning;
  }

  clear(): void {
    this.pendingMutationPreviews.clear();
  }

  createApplyChangesPreview(
    operationId: string,
    plan: {
      apply: PreparedApplyPlan | null;
      applyResultWhenEmpty: ApplyResultPayload | null;
      inserts: PreparedInsertPlan[];
    },
  ): TableMutationPreviewPayload {
    return this.storePreview({ operationId, kind: "applyChanges", plan });
  }

  createInsertPreview(
    operationId: string,
    plan: PreparedInsertPlan,
  ): TableMutationPreviewPayload {
    return this.storePreview({ operationId, kind: "insertRow", plan });
  }

  createDeleteRowsPreview(
    operationId: string,
    plan: PreparedDeletePlan,
  ): TableMutationPreviewPayload {
    return this.storePreview({ operationId, kind: "deleteRows", plan });
  }

  async confirm(
    previewToken: string,
    operationId?: string,
    onDeleteStart?: () => void,
  ): Promise<MutationPreviewExecutionResult | null> {
    const preview = this.pendingMutationPreviews.get(previewToken);
    if (!preview || (operationId && preview.operationId !== operationId)) {
      return null;
    }

    this.pendingMutationPreviews.delete(previewToken);
    if (this.executedOperationIds.has(preview.operationId)) return null;
    if (this.executedOperationIds.size >= MAX_EXECUTED_OPERATION_IDS) {
      const oldest = this.executedOperationIds.values().next().value;
      if (oldest !== undefined) this.executedOperationIds.delete(oldest);
    }
    this.executedOperationIds.add(preview.operationId);

    if (preview.kind === "applyChanges") {
      const operationCount =
        preview.plan.inserts.length +
        ((preview.plan.apply?.updates.length ?? 0) -
          (preview.plan.apply?.skippedRows.length ?? 0));
      if (operationCount > 1) {
        const payload = await executeAtomicSqlApplyPlan(
          this.connectionManager,
          preview.plan.apply,
          preview.plan.inserts,
        );
        return {
          type: "applyResult",
          payload: { ...payload, operationId: preview.operationId },
        };
      }
      let insertApplied = false;
      let changesPossible = false;
      let outcomeUnknown = false;
      let succeededCount = 0;
      const errors: string[] = [];

      for (const insertPlan of preview.plan.inserts) {
        try {
          this.warnAfterWrite(
            await this.mutations.executePreparedInsertPlan(insertPlan),
          );
          succeededCount++;
          insertApplied = true;
        } catch (error: unknown) {
          const normalized = normalizeUnknownError(error);
          const definitelyNoChanges =
            isMutationNotExecutedError(error) ||
            (error instanceof TransactionVerificationError &&
              error.rollbackConfirmed) ||
            (this.connectionManager.getConnection(this.connectionId)?.type ===
              "pg" &&
              (isPostgresStatementRejection(error) ||
                isPostgresStatementRejectedAndRolledBack(error)));
          changesPossible ||= !definitelyNoChanges;
          outcomeUnknown ||= !definitelyNoChanges;
          errors.push(normalized.message);
        }
      }

      if (errors.length > 0 && succeededCount === 0) {
        return {
          type: "applyResult",
          payload: {
            operationId: preview.operationId,
            success: false,
            error: outcomeUnknown
              ? errors.join("; ")
              : `All inserts failed: ${errors.join("; ")}`,
            changesPossible,
            outcomeUnknown,
          },
        };
      }

      if (errors.length > 0) {
        return {
          type: "applyResult",
          payload: {
            operationId: preview.operationId,
            success: false,
            insertApplied: true,
            changesPossible: true,
            outcomeUnknown,
            error: `${succeededCount} row(s) inserted, ${errors.length} failed: ${errors.join("; ")}`,
          },
        };
      }

      const result: ApplyResultPayload = preview.plan.apply
        ? await executePreparedApplyPlan(
            this.connectionManager,
            preview.plan.apply,
          )
        : (preview.plan.applyResultWhenEmpty ?? {
            success: true,
            rowOutcomes: [],
          });

      const { conflictRows, ...rest } = result;
      const payload: ApplyResultPayload = {
        ...rest,
        operationId: preview.operationId,
        ...(insertApplied
          ? {
              insertApplied: true,
              ...(conflictRows && { changesPossible: true }),
            }
          : conflictRows && { conflictRows }),
      };

      if (payload.warning) {
        this.notifyWarning(payload.warning);
      }

      return {
        type: "applyResult",
        payload,
      };
    }

    if (preview.kind === "deleteRows") {
      onDeleteStart?.();
      try {
        this.warnAfterWrite(
          await this.mutations.executePreparedDeletePlan(preview.plan),
        );
        const identities =
          preview.plan.rowIdentities ?? preview.plan.verificationCriteriaList;
        return {
          type: "deleteResult",
          payload: {
            ...buildDeleteResult(identities, {
              affectedRows: preview.plan.verificationCriteriaList.length,
              rowOutcomes: identities.map((primaryKeys, rowIndex) => ({
                rowIndex,
                primaryKeys,
                success: true,
                status: "deleted",
              })),
            }),
            operationId: preview.operationId,
          },
        };
      } catch (error) {
        return {
          type: "deleteResult",
          payload: {
            ...(error instanceof DeleteExecutionError
              ? error.deleteResult
              : buildDeleteResult(
                  preview.plan.rowIdentities ??
                    preview.plan.verificationCriteriaList,
                  getDeleteEvidence(error) ?? { affectedRows: 0 },
                  normalizeUnknownError(error).message,
                )),
            operationId: preview.operationId,
          },
        };
      }
    }

    try {
      this.warnAfterWrite(
        await this.mutations.executePreparedInsertPlan(preview.plan),
      );

      return {
        type: "insertResult",
        payload: { operationId: preview.operationId, success: true },
      };
    } catch (error: unknown) {
      const normalized = normalizeUnknownError(error);
      const outcomeUnknown =
        !isMutationNotExecutedError(error) &&
        !(
          error instanceof TransactionVerificationError &&
          error.rollbackConfirmed
        ) &&
        !(
          this.connectionManager.getConnection(this.connectionId)?.type ===
            "pg" &&
          (isPostgresStatementRejection(error) ||
            isPostgresStatementRejectedAndRolledBack(error))
        );
      return {
        type: "insertResult",
        payload: {
          operationId: preview.operationId,
          success: false,
          error: outcomeUnknown
            ? `${normalized.message} Insert outcome is unknown. Refresh and verify before creating a new insert; do not repeat this insert draft.`
            : normalized.message,
          changesPossible: outcomeUnknown,
          outcomeUnknown,
        },
      };
    }
  }

  private warnAfterWrite(warning: string | undefined): void {
    if (warning) this.notifyWarning(warning);
  }

  cancel(previewToken: string, operationId?: string): void {
    const preview = this.pendingMutationPreviews.get(previewToken);
    if (preview && (!operationId || preview.operationId === operationId)) {
      this.pendingMutationPreviews.delete(previewToken);
    }
  }

  private storePreview(
    preview: PendingTableMutationPreview,
  ): TableMutationPreviewPayload {
    const previewToken = randomUUID();
    if (this.pendingMutationPreviews.size >= MAX_PENDING_MUTATION_PREVIEWS) {
      const oldestToken = this.pendingMutationPreviews.keys().next().value;
      if (oldestToken !== undefined) {
        this.pendingMutationPreviews.delete(oldestToken);
      }
    }
    this.pendingMutationPreviews.set(previewToken, preview);
    return this.buildPreviewPayload(previewToken, preview);
  }

  private buildPreviewPayload(
    previewToken: string,
    preview: PendingTableMutationPreview,
  ): TableMutationPreviewPayload {
    const editorPresentation =
      this.connectionManager.getQueryEditorPresentation(this.connectionId);
    const previewStatements =
      preview.kind === "applyChanges"
        ? [
            ...preview.plan.inserts.flatMap((p) => p.previewStatements),
            ...(preview.plan.apply?.previewStatements ?? []),
          ]
        : preview.plan.previewStatements;
    const title =
      preview.kind === "applyChanges"
        ? `Apply changes to ${this.tableName}`
        : preview.kind === "insertRow"
          ? `Insert row into ${this.tableName}`
          : `Apply changes to ${this.tableName}`;
    const text = formatMutationPreviewSql(
      previewStatements,
      editorPresentation,
    );
    const contentType = resolvePreviewContentType(editorPresentation);
    const confirmationWarning =
      preview.kind === "deleteRows" &&
      preview.plan.executionMode === "sequential" &&
      preview.plan.verificationCriteriaList.length > 1 &&
      this.connectionManager.getConnection(this.connectionId)?.type === "redis"
        ? "Redis deletes keys one at a time. If a key has changed or an operation fails, the result may be partial. Successful deletions are not rolled back."
        : undefined;

    return {
      operationId: preview.operationId,
      previewToken,
      kind: preview.kind,
      title,
      text,
      contentType,
      sql: text,
      statementCount: previewStatements.length,
      ...(confirmationWarning && { confirmationWarning }),
    };
  }
}
