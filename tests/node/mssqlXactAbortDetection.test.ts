import { describe, expect, it } from "vitest";
import { setsMssqlXactAbortOff } from "../../src/extension/dbDrivers/mssql";

describe("setsMssqlXactAbortOff", () => {
  it("finds the setting in the script's code, in any case and spacing", () => {
    expect(setsMssqlXactAbortOff("SET XACT_ABORT OFF; BEGIN TRAN;")).toBe(true);
    expect(setsMssqlXactAbortOff("begin tran\nset\txact_abort\n off")).toBe(
      true,
    );
    expect(
      setsMssqlXactAbortOff("SET /* why */ XACT_ABORT -- now\n OFF;"),
    ).toBe(true);
  });

  it("ignores the words in comments, strings and quoted names", () => {
    for (const sql of [
      "BEGIN TRAN; INSERT INTO dbo.e VALUES (60,1); -- SET XACT_ABORT OFF\nINSERT INTO dbo.e VALUES (10,1); COMMIT;",
      "/* SET XACT_ABORT OFF */ INSERT INTO dbo.e VALUES (1, 2);",
      "/* nested /* SET XACT_ABORT OFF */ still comment */ SELECT 1;",
      "INSERT INTO dbo.notes VALUES (N'SET XACT_ABORT OFF');",
      "SELECT 1 AS [SET XACT_ABORT OFF];",
      'SELECT 1 AS "SET XACT_ABORT OFF";',
      "SET XACT_ABORT ON;",
    ]) {
      expect(setsMssqlXactAbortOff(sql), sql).toBe(false);
    }
  });
});
