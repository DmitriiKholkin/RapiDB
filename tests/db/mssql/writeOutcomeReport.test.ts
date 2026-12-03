import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import type { IDBDriver } from "../../../src/extension/dbDrivers/types";
import { resolveConnectionSeed } from "../../runtime/testRuntimeConfig";
import { createDriver } from "../../support/liveDbHarness";

// What an MCP write's report says SQL Server kept when a script fails,
// checked against what the table holds afterwards.
describe("SQL Server write report after a failing script (live)", () => {
  let driver: IDBDriver;
  let external: IDBDriver;
  const table = `dbo.qa_wr_${randomUUID().replaceAll("-", "").slice(0, 16)}`;

  const sql = async (text: string) => {
    const result = await external.query(text.replaceAll("<t>", table));
    expect(result.error).toBeUndefined();
    return result;
  };
  const write = (text: string) =>
    driver.query(text.replaceAll("<t>", table), undefined, {
      ownSession: true,
      hardCap: 101,
    });
  const ids = async () =>
    (await sql("SELECT id FROM <t> WHERE id > 1 ORDER BY id")).rows.map((row) =>
      Number(Object.values(row)[0]),
    );
  async function reset() {
    await sql("DELETE FROM <t>");
    await sql("INSERT INTO <t> (id) VALUES (1)");
  }

  beforeAll(async () => {
    const config = await resolveConnectionSeed("mssql");
    driver = createDriver("mssql", config);
    external = createDriver("mssql", config);
    await driver.connect();
    await external.connect();
    await sql("CREATE TABLE <t> (id INT PRIMARY KEY)");
  });

  afterAll(async () => {
    try {
      await sql("DROP TABLE <t>");
    } finally {
      await Promise.all([driver.disconnect(), external.disconnect()]);
    }
  });

  it("reports nothing kept when ROLLBACK TRANSACTION to a savepoint undid every change", async () => {
    await reset();
    const result = await write(
      "BEGIN TRANSACTION;\nSAVE TRANSACTION W2O_S;\nINSERT INTO <t> (id) VALUES (102);\nROLLBACK TRANSACTION W2O_S;\nCOMMIT;\nINSERT INTO <t> (id) VALUES (1);",
    );
    expect(await ids()).toEqual([]);
    expect(result.writeReport?.status).toBe("failed");
    expect(result.writeReport?.summary).toMatch(/Nothing took effect/);
  });

  it("keeps the work done before the savepoint", async () => {
    await reset();
    const result = await write(
      "BEGIN TRAN; INSERT INTO <t> (id) VALUES (202); SAVE TRAN s; INSERT INTO <t> (id) VALUES (203); ROLLBACK TRAN s; COMMIT; INSERT INTO <t> (id) VALUES (1);",
    );
    expect(await ids()).toEqual([202]);
    expect(result.writeReport?.status).toBe("partial");
  });

  // SET NOCOUNT ON: DML completes without a row count.
  it("does not report partial when an uncounted UPDATE matched nothing", async () => {
    await reset();
    const result = await write(
      "SET NOCOUNT ON; UPDATE <t> SET id = id WHERE id = -1; INSERT INTO <t> (id) VALUES (1);",
    );
    expect(await ids()).toEqual([]);
    expect(result.writeReport?.status).toBe("unknown");
    expect(result.writeReport?.summary).toMatch(/NOCOUNT/);
  });

  it("does not report failed when an uncounted INSERT ran before the error", async () => {
    await reset();
    const result = await write(
      "SET NOCOUNT ON; INSERT INTO <t> (id) VALUES (402); INSERT INTO <t> (id) VALUES (1);",
    );
    expect(await ids()).toEqual([402]);
    expect(result.writeReport?.status).toBe("unknown");
  });

  it("reports an unknown outcome when it cannot tell which savepoint a rollback went back to", async () => {
    await reset();
    const result = await write(
      "BEGIN TRAN; SAVE TRAN a; INSERT INTO <t> (id) VALUES (302); SAVE TRAN b; INSERT INTO <t> (id) VALUES (303); ROLLBACK TRAN a; COMMIT; INSERT INTO <t> (id) VALUES (1);",
    );
    expect(await ids()).toEqual([]);
    expect(result.writeReport?.status).toBe("unknown");
  });

  // The notes say only what happened: which transaction SQL Server rolled
  // back, and whether one stayed open after an error.
  const ROLLED_BACK_AT_ERROR =
    "SQL Server rolled back the open transaction at the error.";
  const STAYED_OPEN = "stayed open until the script ended it";

  it("says nothing of an open transaction when XACT_ABORT OFF runs in autocommit", async () => {
    await reset();
    const result = await write(
      "SET XACT_ABORT OFF;\nINSERT INTO <t> (id) VALUES (402);\nINSERT INTO <t> (id) VALUES (1);\nINSERT INTO <t> (id) VALUES (403);",
    );
    expect(await ids()).toEqual([402, 403]);
    expect(result.writeReport?.status).toBe("partial");
    expect(result.writeReport?.summary).toMatch(/went on with the batch/);
    expect(result.writeReport?.summary).not.toContain(STAYED_OPEN);
    expect(result.writeReport?.summary).not.toContain(ROLLED_BACK_AT_ERROR);
  });

  it("says a transaction stayed open when XACT_ABORT OFF went on inside one", async () => {
    await reset();
    const result = await write(
      "SET XACT_ABORT OFF;\nBEGIN TRANSACTION;\nINSERT INTO <t> (id) VALUES (412);\nINSERT INTO <t> (id) VALUES (1);\nCOMMIT;",
    );
    expect(await ids()).toEqual([412]);
    expect(result.writeReport?.status).toBe("partial");
    expect(result.writeReport?.summary).toContain(STAYED_OPEN);
    expect(result.writeReport?.summary).not.toContain(ROLLED_BACK_AT_ERROR);
  });

  // Only what SQL Server ran before the error says what XACT_ABORT was then.
  const WAS_OFF = "XACT_ABORT was OFF at the error";
  it.each([
    [
      "is only in a later GO batch that was not submitted",
      "INSERT INTO <t> (id) VALUES (462);\nINSERT INTO <t> (id) VALUES (1);\nINSERT INTO <t> (id) VALUES (463);\nGO\nSET XACT_ABORT OFF;",
      [462],
    ],
    [
      "is in a branch that was not taken",
      "IF 1 = 0 SET XACT_ABORT OFF;\nINSERT INTO <t> (id) VALUES (472);\nINSERT INTO <t> (id) VALUES (1);\nINSERT INTO <t> (id) VALUES (473);",
      [472],
    ],
    [
      "was turned back on before the error",
      "SET XACT_ABORT OFF;\nSET XACT_ABORT ON;\nINSERT INTO <t> (id) VALUES (482);\nINSERT INTO <t> (id) VALUES (1);\nINSERT INTO <t> (id) VALUES (483);",
      [482],
    ],
  ] as const)("does not claim XACT_ABORT OFF when SET XACT_ABORT OFF %s", async (_label, script, kept) => {
    await reset();
    const result = await write(script);
    expect(await ids()).toEqual(kept);
    expect(result.writeReport?.status).toBe("partial");
    expect(result.writeReport?.summary).not.toContain("XACT_ABORT");
    expect(result.writeReport?.summary).not.toMatch(/went on with the batch/);
  });

  it("says the batch went on, but not the setting, when XACT_ABORT changed after the error", async () => {
    await reset();
    const result = await write(
      "SET XACT_ABORT OFF;\nINSERT INTO <t> (id) VALUES (492);\nINSERT INTO <t> (id) VALUES (1);\nSET XACT_ABORT ON;\nINSERT INTO <t> (id) VALUES (493);",
    );
    expect(await ids()).toEqual([492, 493]);
    expect(result.writeReport?.summary).toMatch(/went on with the batch/);
    expect(result.writeReport?.summary).not.toContain("XACT_ABORT");
  });

  it("names XACT_ABORT OFF when it was in force at the error", async () => {
    await reset();
    const result = await write(
      "SET XACT_ABORT OFF;\nINSERT INTO <t> (id) VALUES (502);\nINSERT INTO <t> (id) VALUES (1);\nINSERT INTO <t> (id) VALUES (503);",
    );
    expect(await ids()).toEqual([502, 503]);
    expect(result.writeReport?.summary).toContain(
      `${WAS_OFF}: SQL Server went on with the batch.`,
    );
  });

  it.each([
    [
      "only the script's own ROLLBACK",
      "BEGIN TRANSACTION;\nINSERT INTO <t> (id) VALUES (422);\nROLLBACK;\nINSERT INTO <t> (id) VALUES (1);\nINSERT INTO <t> (id) VALUES (423);",
      [],
      "failed",
    ],
    [
      "only the script's own ROLLBACK, after autocommitted work",
      "INSERT INTO <t> (id) VALUES (432);\nBEGIN TRANSACTION;\nDELETE FROM <t> WHERE id = 1;\nROLLBACK;\nINSERT INTO <t> (id) VALUES (1);\nINSERT INTO <t> (id) VALUES (433);",
      [432],
      "partial",
    ],
  ] as const)("does not blame the error for %s", async (_label, script, kept, status) => {
    await reset();
    const result = await write(script);
    expect(await ids()).toEqual(kept);
    expect(result.writeReport?.status).toBe(status);
    expect(result.writeReport?.summary).not.toContain(ROLLED_BACK_AT_ERROR);
  });

  it("says SQL Server rolled back the transaction open at the error", async () => {
    await reset();
    const result = await write(
      "BEGIN TRANSACTION;\nINSERT INTO <t> (id) VALUES (442);\nINSERT INTO <t> (id) VALUES (1);\nCOMMIT;",
    );
    expect(await ids()).toEqual([]);
    expect(result.writeReport?.status).toBe("failed");
    expect(result.writeReport?.summary).toContain(ROLLED_BACK_AT_ERROR);
  });

  describe("with procedures", () => {
    const procedures = {
      noop: "AS RETURN 0",
      writes: "AS BEGIN INSERT INTO <t> (id) VALUES (950); END",
      writesThenThrows:
        "AS BEGIN INSERT INTO <t> (id) VALUES (951); THROW 50001, 'qa stop', 1; END",
      commitsThenThrows:
        "AS BEGIN BEGIN TRANSACTION; INSERT INTO <t> (id) VALUES (952); COMMIT; THROW 50001, 'qa stop', 1; END",
      throws: "AS BEGIN THROW 50001, 'qa stop', 1; END",
      quietWritesThenThrows:
        "AS BEGIN SET NOCOUNT ON; INSERT INTO <t> (id) VALUES (953); THROW 50001, 'qa stop', 1; END",
      quietWrites:
        "AS BEGIN SET NOCOUNT ON; INSERT INTO <t> (id) VALUES (954); END",
      quietCommitsThenThrows:
        "AS BEGIN SET NOCOUNT ON; BEGIN TRANSACTION; INSERT INTO <t> (id) VALUES (955); COMMIT; THROW 50001, 'qa stop', 1; END",
      writesThenBadDynamic:
        "AS BEGIN INSERT INTO <t> (id) VALUES (956); EXEC('SELEC 1 FROM'); END",
      quietRethrowsBadDynamic:
        "AS BEGIN SET NOCOUNT ON; INSERT INTO <t> (id) VALUES (959); BEGIN TRY EXEC('SELEC 1 FROM'); END TRY BEGIN CATCH THROW; END CATCH END",
      quietDynamicThrows:
        "AS BEGIN SET NOCOUNT ON; INSERT INTO <t> (id) VALUES (960); EXEC('THROW 50001, ''qa stop'', 1'); END",
      quietWritesThenBadDynamic:
        "AS BEGIN SET NOCOUNT ON; INSERT INTO <t> (id) VALUES (957); EXEC('SELEC 1 FROM'); END",
      quietCommitsRethrowsBadDynamic:
        "@x INT = 0 AS BEGIN SET NOCOUNT ON; BEGIN TRANSACTION; INSERT INTO <t> (id) VALUES (963); COMMIT; BEGIN TRY EXEC('SELEC 1 FROM'); END TRY BEGIN CATCH THROW; END CATCH END",
    };
    beforeAll(async () => {
      for (const [name, body] of Object.entries(procedures)) {
        await sql(`CREATE PROCEDURE <t>_${name} ${body}`);
      }
    });
    afterAll(async () => {
      for (const name of Object.keys(procedures)) {
        await sql(`DROP PROCEDURE <t>_${name}`);
      }
    });
    const run = async (script: string) => {
      try {
        return { result: await write(script) };
      } catch (error) {
        return { error };
      }
    };

    it("does not report partial when a procedure that did nothing ran before the error", async () => {
      await reset();
      const { result } = await run(
        "EXEC <t>_noop;\nINSERT INTO <t> (id) VALUES (1);",
      );
      expect(await ids()).toEqual([]);
      expect(result?.writeReport?.status).not.toBe("partial");
      expect(result?.writeReport?.status).toBe("unknown");
    });

    it("reports partial when a procedure wrote before the error", async () => {
      await reset();
      const { result } = await run(
        "EXEC <t>_writes;\nINSERT INTO <t> (id) VALUES (1);",
      );
      expect(await ids()).toEqual([950]);
      expect(result?.writeReport?.status).toBe("partial");
    });

    it("does not report failed when a procedure wrote and then raised an error", async () => {
      await reset();
      const { result, error } = await run("EXEC <t>_writesThenThrows;");
      expect(await ids()).toEqual([951]);
      expect(error).toBeUndefined();
      expect(["partial", "unknown"]).toContain(result?.writeReport?.status);
    });

    it("does not report failed when a procedure committed and then raised an error", async () => {
      await reset();
      const { result, error } = await run("EXEC <t>_commitsThenThrows;");
      expect(await ids()).toEqual([952]);
      expect(error).toBeUndefined();
      expect(["partial", "unknown"]).toContain(result?.writeReport?.status);
    });

    // SET NOCOUNT ON keeps SQL Server from reporting each statement of a
    // procedure: nothing shows the write.
    it("does not report failed when a NOCOUNT procedure wrote and then raised an error", async () => {
      await reset();
      const { result, error } = await run("EXEC <t>_quietWritesThenThrows;");
      expect(await ids()).toEqual([953]);
      expect(error).toBeUndefined();
      expect(result?.writeReport?.status).toBe("unknown");
    });

    it("does not report failed when a NOCOUNT procedure committed and then raised an error", async () => {
      await reset();
      const { result, error } = await run("EXEC <t>_quietCommitsThenThrows;");
      expect(await ids()).toEqual([955]);
      expect(error).toBeUndefined();
      expect(result?.writeReport?.status).toBe("unknown");
      expect(result?.writeReport?.summary).toMatch(
        /procedure the script ran \(EXEC\) may have changed data and committed it/,
      );
    });

    it("does not report failed when a NOCOUNT procedure wrote before the error", async () => {
      await reset();
      const { result } = await run(
        "EXEC <t>_quietWrites;\nINSERT INTO <t> (id) VALUES (1);",
      );
      expect(await ids()).toEqual([954]);
      expect(result?.writeReport?.status).toBe("unknown");
    });

    it("does not report failed when a procedure raised an error", async () => {
      await reset();
      const { result, error } = await run("EXEC <t>_throws;");
      expect(await ids()).toEqual([]);
      // Nothing shows what a procedure did before its error.
      expect(error).toBeUndefined();
      expect(result?.writeReport?.status).toBe("unknown");
    });

    // A syntax error in a batch stops SQL Server from running any of it:
    // the EXEC in its text never ran.
    it("reports failed for a batch with a syntax error and EXEC text", async () => {
      await reset();
      const { result, error } = await run(
        "INSERT INTO <t> (id) VALUES (958);\nSELEC FROM;\nEXEC <t>_writes;",
      );
      expect(await ids()).toEqual([]);
      expect(String(result?.error ?? error)).toMatch(/Incorrect syntax/);
      if (result) {
        expect(result.writeReport?.status).toBe("failed");
        expect(result.writeReport?.summary).not.toMatch(/procedure/);
      }
    });

    // Dynamic SQL a procedure runs is compiled when it runs: its syntax
    // error comes after the procedure's work.
    it.each([
      ["a procedure", "writesThenBadDynamic", 956],
      ["a NOCOUNT procedure", "quietWritesThenBadDynamic", 957],
      ["a NOCOUNT procedure (rethrown)", "quietRethrowsBadDynamic", 959],
    ])("does not report failed when %s wrote and then ran dynamic SQL with a syntax error", async (_name, procedure, id) => {
      await reset();
      const { result, error } = await run(`EXEC <t>_${procedure};`);
      expect(await ids()).toEqual([id]);
      expect(error).toBeUndefined();
      expect(result?.error).toMatch(/Incorrect syntax/);
      expect(["partial", "unknown"]).toContain(result?.writeReport?.status);
    });

    // A procedure call that is the first statement of a batch needs no EXEC.
    it.each([
      ["alone", "<t>_quietCommitsRethrowsBadDynamic"],
      ["with an argument", "<t>_quietCommitsRethrowsBadDynamic 1"],
      [
        "unqualified, with a named argument",
        `${table.replace("dbo.", "")}_quietCommitsRethrowsBadDynamic @x = 1;`,
      ],
    ])("does not report failed when a procedure called without EXEC (%s) committed and then rethrew a dynamic SQL error", async (_name, script) => {
      await reset();
      const { result, error } = await run(script);
      expect(await ids()).toEqual([963]);
      expect(error).toBeUndefined();
      expect(result?.error).toMatch(/Incorrect syntax/);
      expect(["partial", "unknown"]).toContain(result?.writeReport?.status);
    });

    it.each([
      ["a misspelled keyword", "SELEC 1 FROM;"],
      ["a misspelled INSERT", "INSRT INTO <t> (id) VALUES (964);"],
    ])("reports failed for a batch of %s, read like a procedure call", async (_name, script) => {
      await reset();
      const { result, error } = await run(script);
      expect(await ids()).toEqual([]);
      expect(String(result?.error ?? error)).toMatch(/Incorrect syntax/);
      if (result) expect(result.writeReport?.status).toBe("failed");
    });

    it("does not report failed when a NOCOUNT procedure wrote and then its dynamic SQL raised an error", async () => {
      await reset();
      const { result, error } = await run("EXEC <t>_quietDynamicThrows;");
      expect(await ids()).toEqual([960]);
      expect(error).toBeUndefined();
      expect(["partial", "unknown"]).toContain(result?.writeReport?.status);
    });

    // sp_describe_undeclared_parameters, which tells a batch that never ran,
    // also fails batches that compile and run: SQL Server resolves a name
    // missing at compile time when it reaches the statement, after the EXEC
    // before it ran. Such an error is not wrapped in 11501, and the
    // procedure's completion shows it ran: neither may be reported as
    // nothing having taken effect.
    describe("compile probe", () => {
      const made = `${table}_made`;
      afterAll(async () => {
        await sql(`DROP TABLE IF EXISTS ${made}`);
      });

      it.each([
        ["a missing temporary table", "SELECT * FROM #qa_missing;", "last"],
        ["a missing table", "SELECT * FROM <t>_missing;", "last"],
        [
          "a missing table after USE",
          "USE master;\nSELECT * FROM dbo.qa_missing_after_use;",
          "last",
        ],
        [
          "a missing column of a temporary table the batch created",
          "CREATE TABLE #qa_made (id INT);\nSELECT nope FROM #qa_made;",
          "first",
        ],
        [
          "a missing column of a table the batch created",
          `CREATE TABLE ${made} (id INT);\nSELECT nope FROM ${made};`,
          "first",
        ],
      ])("does not report failed for an error at %s after a NOCOUNT procedure wrote", async (_name, tail, order) => {
        await reset();
        await sql(`DROP TABLE IF EXISTS ${made}`);
        const script =
          order === "first"
            ? `${tail.split("\n")[0]}\nEXEC <t>_quietWrites;\n${tail.split("\n")[1]}`
            : `EXEC <t>_quietWrites;\n${tail}`;
        const { result, error } = await run(script);
        expect(await ids()).toEqual([954]);
        expect(error).toBeUndefined();
        expect(result?.error).toMatch(/Invalid (object|column) name/);
        expect(result?.writeReport?.status).not.toBe("failed");
      });

      // Under SET NOCOUNT ON SQL Server sends no completion for statements
      // of dynamic SQL: nothing shows the insert ran before the error.
      it.each([
        [
          "set in an earlier batch",
          "SET NOCOUNT ON;\nGO\nEXEC('INSERT INTO <t> (id) VALUES (970)');\nSELECT * FROM <t>_missing;",
        ],
        [
          "set in the dynamic SQL",
          "EXEC('SET NOCOUNT ON; INSERT INTO <t> (id) VALUES (970)');\nSELECT * FROM <t>_missing;",
        ],
        [
          "set in an earlier batch, sp_executesql",
          "SET NOCOUNT ON;\nGO\nEXEC sp_executesql N'INSERT INTO <t> (id) VALUES (970)';\nSELECT * FROM #qa_missing;",
        ],
      ])("does not report failed when dynamic SQL wrote without a completion (NOCOUNT %s)", async (_name, script) => {
        await reset();
        const { result, error } = await run(script);
        expect(await ids()).toEqual([970]);
        expect(error).toBeUndefined();
        expect(result?.writeReport?.status).not.toBe("failed");
      });

      // A table variable is bound when the batch compiles: nothing ran.
      it("does not claim the procedure ran for a table variable's missing column", async () => {
        await reset();
        const { result, error } = await run(
          "DECLARE @v TABLE (id INT);\nEXEC <t>_quietWrites;\nSELECT nope FROM @v;",
        );
        expect(await ids()).toEqual([]);
        expect(String(result?.error ?? error)).toMatch(/Invalid column name/);
        expect(result?.writeReport?.status ?? "failed").toMatch(
          /failed|unknown/,
        );
      });

      it.each([
        [
          "a temporary table",
          "CREATE TABLE #qa_tmp (id INT);\nINSERT INTO #qa_tmp VALUES (1);\nEXEC <t>_writes;\nSELECT * FROM #qa_tmp;\nSELEC FROM;",
        ],
        [
          "a table it creates",
          `CREATE TABLE ${made} (id INT);\nINSERT INTO ${made} VALUES (1);\nEXEC <t>_writes;\nSELECT * FROM ${made};\nSELEC FROM;`,
        ],
        [
          "a table variable",
          "DECLARE @v TABLE (id INT);\nINSERT INTO @v VALUES (1);\nEXEC <t>_writes;\nSELEC FROM;",
        ],
      ])("reports failed for a syntax error in a batch with %s and EXEC text", async (_name, script) => {
        await reset();
        await sql(`DROP TABLE IF EXISTS ${made}`);
        const { result, error } = await run(script);
        expect(await ids()).toEqual([]);
        expect(String(result?.error ?? error)).toMatch(/Incorrect syntax/);
        if (result) expect(result.writeReport?.status).toBe("failed");
      });

      // The probe compiles the text only: the INSERT and the procedure's
      // insert never run.
      it("runs nothing of the batch it probes", async () => {
        await reset();
        const result = await external.query(
          "EXEC sys.sp_describe_undeclared_parameters @tsql = ?;",
          [
            `INSERT INTO ${table} (id) VALUES (961);\nEXEC ${table}_writes;\nINSERT INTO ${table} (id) VALUES (962);`,
          ],
        );
        expect(result.error).toBeUndefined();
        expect(await ids()).toEqual([]);
      });
    });

    it("reports failed when a procedure's write was rolled back with the script's transaction", async () => {
      await reset();
      const { result } = await run(
        "BEGIN TRANSACTION;\nEXEC <t>_writesThenThrows;\nCOMMIT;",
      );
      expect(await ids()).toEqual([]);
      expect(result?.writeReport?.status).not.toBe("partial");
    });
  });

  it("tells an explicit ROLLBACK from the one at a later error", async () => {
    await reset();
    const result = await write(
      "BEGIN TRANSACTION;\nINSERT INTO <t> (id) VALUES (452);\nROLLBACK;\nBEGIN TRANSACTION;\nINSERT INTO <t> (id) VALUES (453);\nINSERT INTO <t> (id) VALUES (1);\nCOMMIT;",
    );
    expect(await ids()).toEqual([]);
    expect(result.writeReport?.summary).toContain(ROLLED_BACK_AT_ERROR);
  });
});
