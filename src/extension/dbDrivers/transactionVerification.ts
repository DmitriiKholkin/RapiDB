import { throwIfTransactionCancelled } from "./timeout";
import type {
  IDBDriver,
  TransactionContext,
  TransactionOperation,
  TransactionVerification,
} from "./types";

export interface TransactionVerificationFailure {
  rowIndex: number;
  batchRows?: number[];
  columns: string[];
  message: string;
  mutation?: "insert" | "update";
}

export class TransactionVerificationError extends Error {
  readonly name = "TransactionVerificationError";
  rollbackConfirmed = false;
  constructor(readonly verificationFailure: TransactionVerificationFailure) {
    super(
      `${verificationFailure.mutation === "insert" ? "INSERT" : "UPDATE"} verification failed. ${verificationFailure.message}`,
    );
  }
}

export class TransactionIdentityStore {
  private readonly rows = new Map<number, Record<string, unknown>[]>();

  async capture(
    index: number,
    operation: TransactionOperation,
    returnedRows: Record<string, unknown>[],
    read: (
      sql: string,
      params: unknown[],
    ) => Promise<Record<string, unknown>[]>,
  ): Promise<void> {
    const capture = operation.captureIdentity;
    if (!capture) return;
    this.rows.set(
      index,
      capture.sql
        ? await read(capture.sql, capture.params ?? [])
        : returnedRows,
    );
  }

  resolve(
    verifications: TransactionVerification[] | undefined,
  ): TransactionVerification[] | undefined {
    return verifications?.map((verification) => {
      if (!verification.identity) return verification;
      const { operationIndex, parameterIndexes, allowNull } =
        verification.identity;
      const rows = this.rows.get(operationIndex);
      const params = [...verification.params];
      parameterIndexes.forEach((parameterIndex, index) => {
        const value = rows?.[0]?.[`__col_${index}`];
        if (
          rows?.length !== 1 ||
          (value === null && !allowNull) ||
          value === undefined ||
          (typeof value === "number" &&
            (!Number.isFinite(value) ||
              (Number.isInteger(value) && !Number.isSafeInteger(value))))
        ) {
          throw new TransactionVerificationError({
            rowIndex: verification.rowIndex,
            mutation: verification.mutation,
            columns: verification.values.map(({ column }) => column.name),
            message:
              value === null && verification.identity?.onlyRequested
                ? "The row is not stored under the requested primary key."
                : verification.mutation === "update"
                  ? "The updated row identity could not be captured reliably."
                  : "The inserted row identity could not be captured reliably.",
          });
        }
        params[parameterIndex] = value;
      });
      return verification.identity.returned
        ? { ...verification, returnedRows: rows ?? [] }
        : { ...verification, params };
    });
  }
}

export async function verifyTransaction(
  driver: Pick<IDBDriver, "checkPersistedEdit">,
  verifications: readonly TransactionVerification[] | undefined,
  read: (
    verification: TransactionVerification,
  ) => Promise<Record<string, unknown>[]>,
  context?: TransactionContext,
): Promise<void> {
  for (const verification of verifications ?? []) {
    throwIfTransactionCancelled(context);
    let rows: Record<string, unknown>[];
    const byPosition = verification.batch?.map(
      () => [] as Record<string, unknown>[],
    );
    try {
      rows = verification.returnedRows ?? (await read(verification));
      if (!rows.length) {
        for (const reused of verification.reusedKeyReads?.() ?? []) {
          throwIfTransactionCancelled(context);
          rows = await read({ ...verification, ...reused });
          if (rows.length) break;
        }
      }
      if (byPosition) {
        for (const row of rows) {
          const tag = row[`__col_${verification.values.length}`];
          const member = byPosition[Number(tag)];
          if (!member || String(Number(tag)) !== String(tag))
            throw new Error("Invalid verification row position.");
          member.push(row);
        }
      }
    } catch (error) {
      throwIfTransactionCancelled(context);
      throw new TransactionVerificationError({
        rowIndex: verification.rowIndex,
        ...(verification.batch
          ? { batchRows: verification.batch.map((v) => v.rowIndex) }
          : {}),
        mutation: verification.mutation,
        columns: verification.values.map(({ column }) => column.name),
        message: `Verification query failed: ${error instanceof Error ? error.message : String(error)}`,
      });
    }
    throwIfTransactionCancelled(context);
    if (verification.batch && byPosition) {
      for (const [index, member] of verification.batch.entries()) {
        throwIfTransactionCancelled(context);
        checkRow(driver, member, byPosition[index]);
      }
    } else checkRow(driver, verification, rows);
    throwIfTransactionCancelled(context);
  }
}

function checkRow(
  driver: Pick<IDBDriver, "checkPersistedEdit">,
  verification: TransactionVerification,
  rows: Record<string, unknown>[],
) {
  if (rows.length !== 1) {
    throw new TransactionVerificationError({
      rowIndex: verification.rowIndex,
      mutation: verification.mutation,
      columns: verification.values.map(({ column }) => column.name),
      message:
        "The persisted row could not be read back uniquely for verification.",
    });
  }
  const columns: string[] = [];
  const messages: string[] = [];
  verification.values.forEach(
    ({ column, expectedValue, originalValue }, index) => {
      const check = driver.checkPersistedEdit(column, expectedValue, {
        persistedValue: rows[0][`__col_${index}`],
        ...(originalValue !== undefined ? { originalValue } : {}),
      });
      if (!check?.ok) {
        columns.push(column.name);
        messages.push(
          check?.message ??
            `${column.name} could not be confirmed against the persisted value.`,
        );
      }
    },
  );
  if (columns.length) {
    throw new TransactionVerificationError({
      rowIndex: verification.rowIndex,
      mutation: verification.mutation,
      columns,
      message: messages.join("; "),
    });
  }
}
