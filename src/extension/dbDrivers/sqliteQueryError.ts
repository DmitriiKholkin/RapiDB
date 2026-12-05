export function isSqliteInterrupt(error: object): boolean {
  const { code, sqliteEngineCode, sqliteEngineReported, message } = error as {
    code?: unknown;
    sqliteEngineCode?: unknown;
    sqliteEngineReported?: unknown;
    message?: unknown;
  };
  const nativeCode = sqliteEngineReported === true ? sqliteEngineCode : code;
  return nativeCode === undefined
    ? message === "interrupted"
    : nativeCode === "SQLITE_INTERRUPT";
}
