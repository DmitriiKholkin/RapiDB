import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { queryNoEffectReason } from "../../../src/extension/dbDrivers/queryErrorOutcome";
import type { IDBDriver } from "../../../src/extension/dbDrivers/types";
import { TableDataService } from "../../../src/extension/tableDataService";
import type { ConnectionConfig } from "../../../src/shared/connectionConfig";
import type { FilterExpression } from "../../../src/shared/tableTypes";
import { resolveConnectionSeed } from "../../runtime/testRuntimeConfig";
import { createDriver } from "../../support/liveDbHarness";

// What an MCP write's report says Oracle committed, checked against what the
// table holds afterwards.
describe("Oracle write report after a failing script", () => {
  let config: ConnectionConfig;
  let driver: IDBDriver;
  let external: IDBDriver;
  let table: string;
  let qualified: string;
  let schema: string;

  const sql = async (text: string) => {
    const result = await external.query(text.replaceAll("<t>", qualified));
    expect(result.error).toBeUndefined();
    return result;
  };
  const write = (text: string) =>
    driver.query(text.replaceAll("<t>", qualified), undefined, {
      ownSession: true,
      hardCap: 101,
    });
  const ids = async () =>
    (await sql("SELECT ID FROM <t> WHERE ID > 1 ORDER BY ID")).rows.map((row) =>
      Number(Object.values(row)[0]),
    );

  beforeAll(async () => {
    config = await resolveConnectionSeed("oracle");
    schema = config.username?.toUpperCase() ?? "";
    table =
      `QA_WR_${randomUUID().replaceAll("-", "").slice(0, 16)}`.toUpperCase();
    driver = createDriver("oracle", config);
    external = createDriver("oracle", config);
    await driver.connect();
    await external.connect();
    qualified = driver.qualifiedTableName(config.database ?? "", schema, table);
    await sql(
      "CREATE TABLE <t> (ID NUMBER(5) PRIMARY KEY, TAG VARCHAR2(40), R RAW(10), B BLOB)",
    );
  });

  afterAll(async () => {
    try {
      await sql("DROP TABLE <t> PURGE");
    } finally {
      await Promise.all([driver.disconnect(), external.disconnect()]);
    }
  });

  async function reset() {
    await sql("DELETE FROM <t>");
    await sql("INSERT INTO <t> (ID) VALUES (1)");
  }

  it("reports work committed before ROLLBACK TO SAVEPOINT and COMMIT", async () => {
    await reset();
    const result = await write(
      "INSERT INTO <t> (ID) VALUES (50); SAVEPOINT QA_SP; INSERT INTO <t> (ID) VALUES (51); ROLLBACK TO QA_SP; COMMIT; INSERT INTO <t> (ID) VALUES (1);",
    );
    expect(await ids()).toEqual([50]);
    expect(result.writeReport?.status).toBe("partial");
    expect(result.writeReport?.summary).toMatch(
      /statement 5 \(COMMIT\) was the last to commit/i,
    );
    expect(result.writeReport?.summary).not.toMatch(
      /rolled back the transaction/,
    );
  });

  it("does not count ALTER SESSION as a statement that commits", async () => {
    await reset();
    const result = await write(
      "INSERT INTO <t> (ID) VALUES (30); ALTER SESSION SET TIME_ZONE = '+09:30'; INSERT INTO <t> (ID) VALUES (1);",
    );
    expect(await ids()).toEqual([]);
    expect(result.writeReport?.status).toBe("failed");
    expect(result.writeReport?.summary).not.toMatch(/committed/);
  });

  it("does not count SET TRANSACTION as a statement that commits", async () => {
    await reset();
    const result = await write(
      "SET TRANSACTION READ WRITE;\nINSERT INTO <t> (ID) VALUES (102);\nDELETE FROM <t> WHERE ID = 132;\nUPDATE <t> SET TAG = 'x' WHERE ID = 102;\nINSERT INTO <t> (ID) VALUES (103);\nINSERT INTO <t> (ID) VALUES (1);",
    );
    expect(await ids()).toEqual([]);
    expect(result.writeReport?.status).toBe("failed");
    expect(result.writeReport?.summary).not.toMatch(/independently/);
  });

  it("does not include work an explicit ROLLBACK undid in what was committed", async () => {
    await reset();
    const result = await write(
      "INSERT INTO <t> (ID) VALUES (20); ROLLBACK; INSERT INTO <t> (ID) VALUES (21); COMMIT; INSERT INTO <t> (ID) VALUES (1);",
    );
    expect(await ids()).toEqual([21]);
    expect(result.writeReport?.status).toBe("partial");
    const summary = result.writeReport?.summary ?? "";
    expect(summary).not.toMatch(/Statements 1–4 were committed/);
    expect(summary).toMatch(/statement 4 \(COMMIT\) was the last to commit/i);
    expect(summary).toMatch(/except work that a ROLLBACK/);
  });

  it("reports an explicit COMMIT after a PL/SQL block as one that may have committed", async () => {
    await reset();
    const result = await write(
      "BEGIN INSERT INTO <t> (ID) VALUES (60); END;\n/\nCOMMIT; INSERT INTO <t> (ID) VALUES (1);",
    );
    expect(await ids()).toEqual([60]);
    expect(result.writeReport?.status).toBe("unknown");
    // What the block did is not known: its COMMIT is not named as one that
    // committed work.
    expect(result.writeReport?.summary).not.toMatch(/was the last to commit/i);
    expect(result.writeReport?.summary).toMatch(
      /statement 2 \(COMMIT\) may have committed/i,
    );
  });

  // A block can end the caller's transaction: the INSERT before it may be
  // gone, and a COMMIT after it may have had nothing to commit.
  it("does not name a COMMIT after a block that rolled back the work before it", async () => {
    await reset();
    const result = await write(
      "INSERT INTO <t> (ID) VALUES (61);\nBEGIN ROLLBACK; END;\n/\nCOMMIT;\nINSERT INTO <t> (ID) VALUES (1);",
    );
    expect(await ids()).toEqual([]);
    expect(result.writeReport?.status).toBe("unknown");
    expect(result.writeReport?.summary).not.toMatch(/was the last to commit/i);
  });

  it("reports unknown, not partial, when a PL/SQL block raises before any confirmed work", async () => {
    await reset();
    const result = await write(
      "BEGIN RAISE_APPLICATION_ERROR(-20001, 'qa stop'); END;",
    );
    expect(await ids()).toEqual([]);
    expect(result.writeReport?.status).toBe("unknown");
  });

  it.each([
    [
      "a PL/SQL block",
      "BEGIN INSERT INTO <t> (ID) VALUES (82); COMMIT; RAISE_APPLICATION_ERROR(-20001, 'qa stop'); END;",
      82,
    ],
    [
      "a block with an autonomous transaction",
      "DECLARE PROCEDURE p IS PRAGMA AUTONOMOUS_TRANSACTION; BEGIN INSERT INTO <t> (ID) VALUES (83); COMMIT; END; BEGIN p; RAISE_APPLICATION_ERROR(-20001, 'qa stop'); END;",
      83,
    ],
  ])("reports unknown, never failed, when %s commits and then raises", async (_, block, id) => {
    await reset();
    const result = await write(block);
    expect(await ids()).toEqual([id]);
    expect(result.writeReport?.status).toBe("unknown");
    expect(result.failedStatement).toEqual({ number: 1, of: 1 });
    expect(result.writeReport?.summary).toMatch(
      /may have committed work of its own before its error/,
    );
  });

  it("reports unknown, never failed, when a CALL commits and then raises", async () => {
    await reset();
    const procedure = `QA_WR_P_${randomUUID().replaceAll("-", "").slice(0, 8)}`;
    await sql(
      `CREATE PROCEDURE ${procedure} AS BEGIN INSERT INTO <t> (ID) VALUES (84); COMMIT; RAISE_APPLICATION_ERROR(-20001, 'qa stop'); END;`,
    );
    try {
      const result = await write(`CALL ${procedure}()`);
      expect(await ids()).toEqual([84]);
      expect(result.writeReport?.status).toBe("unknown");
    } finally {
      await sql(`DROP PROCEDURE ${procedure}`);
    }
  });

  it("reports failed when a PL/SQL block does not compile", async () => {
    await reset();
    const result = await write(
      "BEGIN INSERT INTO <t> (ID) VALUES (85); COMMIT; QA_NO_SUCH_PROCEDURE; END;",
    ).catch((error: unknown) => ({ error }));
    expect(await ids()).toEqual([]);
    expect("error" in result && queryNoEffectReason(result.error)).toMatch(
      /could not compile/,
    );
  });

  // Dynamic PL/SQL is compiled when the block runs it: its ORA-06550 comes
  // after the block's own work.
  it.each([
    [
      "dynamic PL/SQL",
      "BEGIN INSERT INTO <t> (ID) VALUES (86); COMMIT; EXECUTE IMMEDIATE 'BEGIN QA_NO_SUCH_PROCEDURE; END;'; END;",
      86,
    ],
    [
      "dynamic SQL",
      "BEGIN INSERT INTO <t> (ID) VALUES (87); COMMIT; EXECUTE IMMEDIATE 'SELEC 1 FROM DUAL'; END;",
      87,
    ],
  ])("reports unknown, never failed, when a block commits and then runs %s that does not compile", async (_, block, id) => {
    await reset();
    let thrown: unknown;
    const result = await write(block).catch((error: unknown) => {
      thrown = error;
      return undefined;
    });
    expect(await ids()).toEqual([id]);
    expect(thrown).toBeUndefined();
    expect(result?.writeReport?.status).toBe("unknown");
  });

  it("reports partial when a PL/SQL block raises after committed work", async () => {
    await reset();
    const result = await write(
      "INSERT INTO <t> (ID) VALUES (81); COMMIT; BEGIN RAISE_APPLICATION_ERROR(-20001, 'qa stop'); END;",
    );
    expect(await ids()).toEqual([81]);
    expect(result.writeReport?.status).toBe("partial");
    expect(result.writeReport?.summary).toMatch(
      /statement 2 \(COMMIT\) was the last to commit/i,
    );
  });

  it("names the COMMIT that committed work, not a later one after a PL/SQL block", async () => {
    await reset();
    const result = await write(
      "INSERT INTO <t> (ID) VALUES (80); COMMIT; BEGIN NULL; END;\n/\nCOMMIT; INSERT INTO <t> (ID) VALUES (1);",
    );
    expect(await ids()).toEqual([80]);
    expect(result.writeReport?.status).toBe("partial");
    const summary = result.writeReport?.summary ?? "";
    expect(summary).toMatch(/statement 2 \(COMMIT\) was the last to commit/i);
    expect(summary).not.toMatch(/statement 4 \(COMMIT\) was the last/i);
    expect(summary).toMatch(/statement 4 \(COMMIT\) may also have committed/i);
  });

  // Oracle commits the open transaction once it has parsed a DDL statement.
  it.each([
    ["ORA-01408", "CREATE INDEX QA_WR_NO_SUCH_INDEX ON <t> (ID)"],
    ["ORA-01418", "DROP INDEX QA_WR_NO_SUCH_INDEX"],
    ["ORA-01451", "ALTER TABLE <t> MODIFY (TAG NULL)"],
    ["ORA-02260", "ALTER TABLE <t> ADD PRIMARY KEY (TAG)"],
    ["ORA-02261", "ALTER TABLE <t> ADD UNIQUE (ID)"],
    ["ORA-02289", "DROP SEQUENCE QA_WR_NO_SUCH_SEQUENCE"],
    ["ORA-02443", "ALTER TABLE <t> DROP CONSTRAINT QA_WR_NO_SUCH_CONSTRAINT"],
    ["ORA-04043", "DROP PROCEDURE QA_WR_NO_SUCH_PROCEDURE"],
  ])("counts the work committed before a DDL statement failing with %s", async (code, ddl) => {
    await reset();
    const result = await write(`INSERT INTO <t> (ID) VALUES (26);\n${ddl};`);
    expect(result.error).toMatch(new RegExp(code));
    expect(await ids()).toEqual([26]);
    expect(result.writeReport?.status).toBe("partial");
  });

  it.each([
    ["ORA-00901", "CREATE QA_BOGUS <t>_X (ID INT)"],
    ["ORA-00906", "CREATE INDEX QA_WR_NO_SUCH_INDEX ON <t> ID"],
    ["ORA-00907", "CREATE INDEX QA_WR_NO_SUCH_INDEX ON <t> (ID ID)"],
    ["ORA-00911", "CREATE TABLE <t>_X (ID INT)"],
    // Oracle 23ai: a keyword out of place (ORA-00933 before it).
    ["ORA-03049", "DROP TABLE <t> QA_BOGUS"],
    ["ORA-03050", "ALTER TABLE <t> ADD CONSTRAINT QA_WR_C UNIQUE ID"],
    ["ORA-00940", "ALTER QA_BOGUS <t>"],
    ["ORA-00950", "DROP QA_BOGUS <t>"],
    ["ORA-01735", "ALTER TABLE <t> QA_BOGUS"],
  ])("reports nothing committed when a DDL statement fails to parse with %s", async (code, ddl) => {
    await reset();
    const result = await write(`INSERT INTO <t> (ID) VALUES (27);\n${ddl};`);
    expect(result.error).toMatch(new RegExp(code));
    expect(await ids()).toEqual([]);
    expect(result.writeReport?.status).toBe("failed");
  });

  it.each([
    ["an existing table (ORA-00955)", "CREATE TABLE <t> (ID INT)"],
    [
      "a missing table (ORA-00942)",
      `DROP TABLE QA_WR_MISSING_${randomUUID().replaceAll("-", "").slice(0, 8)}`,
    ],
    ["an existing column (ORA-01430)", "ALTER TABLE <t> ADD (TAG INT)"],
    // The test user has no CREATE USER privilege.
    [
      "a missing privilege (ORA-01031)",
      'CREATE USER QA_WR_NOPE IDENTIFIED BY "x1"',
    ],
  ])("reports the work a DDL statement failing on %s committed before it ran", async (_, ddl) => {
    await reset();
    const result = await write(`INSERT INTO <t> (ID) VALUES (25);\n${ddl};`);
    expect(await ids()).toEqual([25]);
    expect(result.writeReport?.status).toBe("partial");
    expect(result.writeReport?.summary).toMatch(
      /Oracle committed the work before statement 2 \(\w+\)/,
    );
  });

  it("names a failing DDL statement's commit after an earlier COMMIT", async () => {
    await reset();
    const result = await write(
      "INSERT INTO <t> (ID) VALUES (30); COMMIT; INSERT INTO <t> (ID) VALUES (31); CREATE TABLE <t> (ID INT);",
    );
    expect(await ids()).toEqual([30, 31]);
    expect(result.writeReport?.status).toBe("partial");
    const summary = result.writeReport?.summary ?? "";
    expect(summary).not.toMatch(/statement 2 \(COMMIT\) was the last/i);
    expect(summary).toMatch(
      /Oracle committed the work before statement 4 \(CREATE\)/,
    );
  });

  it("names the last COMMIT that committed work, not a later empty one", async () => {
    await reset();
    const result = await write(
      "INSERT INTO <t> (ID) VALUES (70); COMMIT; COMMIT; INSERT INTO <t> (ID) VALUES (1);",
    );
    expect(await ids()).toEqual([70]);
    expect(result.writeReport?.status).toBe("partial");
    const summary = result.writeReport?.summary ?? "";
    expect(summary).toMatch(/statement 2 \(COMMIT\) was the last to commit/i);
    expect(summary).not.toMatch(/statement 3/i);
  });

  it("does not say a failing DDL statement committed work when none was pending", async () => {
    await reset();
    const result = await write(
      "INSERT INTO <t> (ID) VALUES (71); COMMIT; CREATE TABLE <t> (ID INT);",
    );
    expect(await ids()).toEqual([71]);
    expect(result.writeReport?.status).toBe("partial");
    const summary = result.writeReport?.summary ?? "";
    expect(summary).toMatch(/statement 2 \(COMMIT\) was the last to commit/i);
    expect(summary).not.toMatch(/Oracle committed the work before statement 3/);
  });

  it("reports unknown when a DDL error can come before or after the commit", async () => {
    await reset();
    // ORA-00904 comes from parsing or, as here, from running the statement.
    const result = await write(
      "INSERT INTO <t> (ID) VALUES (35); ALTER TABLE <t> DROP COLUMN QA_NOPE;",
    );
    expect(await ids()).toEqual([35]);
    expect(result.writeReport?.status).toBe("unknown");
    expect(result.writeReport?.summary).toMatch(
      /does not show whether it came before or after that commit/,
    );
  });

  it("reports nothing committed when a DDL statement does not parse", async () => {
    await reset();
    const result = await write(
      "INSERT INTO <t> (ID) VALUES (40); CREATE TABLE <t> (ID INT) QA_BOGUS_OPTION;",
    );
    expect(await ids()).toEqual([]);
    expect(result.writeReport?.status).toBe("failed");
    expect(result.writeReport?.summary).not.toMatch(/committed/);
  });

  // Oracle 23ai: CREATE … IF NOT EXISTS and DROP … IF EXISTS succeed
  // without doing anything where the object is already as asked.
  it.each([
    ["CREATE TABLE IF NOT EXISTS <t> (ID INT)"],
    [
      `DROP TABLE IF EXISTS QA_WR_MISSING_${randomUUID().replaceAll("-", "").slice(0, 8)}`,
    ],
    ["create sequence if not exists QA_WR_SEQ_IF"],
  ])("does not count a conditional DDL statement as committed work: %s", async (ddl) => {
    await reset();
    await external.query("CREATE SEQUENCE QA_WR_SEQ_IF").catch(() => undefined);
    try {
      const result = await write(`${ddl}; INSERT INTO <t> (ID) VALUES (1);`);
      expect(result.error).toMatch(/ORA-00001/);
      expect(await ids()).toEqual([]);
      expect(result.writeReport?.status).toBe("unknown");
      expect(result.writeReport?.summary).not.toMatch(/was the last to commit/);
    } finally {
      await external.query("DROP SEQUENCE QA_WR_SEQ_IF").catch(() => undefined);
    }
  });

  // The answer is the same as for one that found the table: the change is
  // possible work, never reported as missing.
  it("reports unknown when a conditional DDL statement did create its object", async () => {
    await reset();
    const created = qualified.replace(/"$/, '_N"');
    try {
      const result = await write(
        `CREATE TABLE IF NOT EXISTS ${created} (ID INT); INSERT INTO <t> (ID) VALUES (1);`,
      );
      expect(result.error).toMatch(/ORA-00001/);
      expect((await sql(`SELECT COUNT(*) FROM ${created}`)).rows).toHaveLength(
        1,
      );
      expect(result.writeReport?.status).toBe("unknown");
      expect(result.writeReport?.summary).toMatch(/IF \[NOT\] EXISTS/);
    } finally {
      await external
        .query(`DROP TABLE ${created} PURGE`)
        .catch(() => undefined);
    }
  });

  it("still counts the work a conditional DDL statement committed before it", async () => {
    await reset();
    const result = await write(
      "INSERT INTO <t> (ID) VALUES (42); CREATE TABLE IF NOT EXISTS <t> (ID INT); INSERT INTO <t> (ID) VALUES (1);",
    );
    expect(result.error).toMatch(/ORA-00001/);
    expect(await ids()).toEqual([42]);
    expect(result.writeReport?.status).toBe("partial");
    expect(result.writeReport?.summary).toMatch(
      /statement 2 \(CREATE\) was the last to commit/i,
    );
  });

  it("reports the DML count when a later SELECT returns rows", async () => {
    await reset();
    const result = await write(
      "INSERT INTO <t> (ID, TAG) VALUES (32, SESSIONTIMEZONE); SELECT SESSIONTIMEZONE FROM DUAL;",
    );
    expect(result.error).toBeUndefined();
    expect(result.rows).toHaveLength(1);
    expect(result.affectedRows).toBe(1);
  });
});

describe("Oracle zero-length binary filters", () => {
  let config: ConnectionConfig;
  let driver: IDBDriver;
  let service: TableDataService;
  let scope: [string, string, string, string];
  let qualified: string;

  beforeAll(async () => {
    config = await resolveConnectionSeed("oracle");
    const schema = config.username?.toUpperCase() ?? "";
    const table =
      `QA_BIN_${randomUUID().replaceAll("-", "").slice(0, 16)}`.toUpperCase();
    driver = createDriver("oracle", config);
    await driver.connect();
    service = new TableDataService({
      getConnection: () => config,
      getDriver: () => driver,
    } as never);
    scope = [config.id, config.database ?? "", schema, table];
    qualified = driver.qualifiedTableName(config.database ?? "", schema, table);
    for (const text of [
      `CREATE TABLE ${qualified} (ID NUMBER(5) PRIMARY KEY, R RAW(10), B BLOB)`,
      `INSERT INTO ${qualified} (ID, R, B) VALUES (1, HEXTORAW('00FE'), EMPTY_BLOB())`,
      `INSERT INTO ${qualified} (ID, R, B) VALUES (2, NULL, HEXTORAW('01'))`,
      `INSERT INTO ${qualified} (ID, R, B) VALUES (3, NULL, NULL)`,
      // 3,000 bytes: more than a RAW bind holds.
      `DECLARE b BLOB; BEGIN DBMS_LOB.CREATETEMPORARY(b, TRUE); DBMS_LOB.WRITEAPPEND(b, 1500, HEXTORAW(RPAD('AB', 3000, 'AB'))); DBMS_LOB.WRITEAPPEND(b, 1500, HEXTORAW(RPAD('AB', 3000, 'AB'))); INSERT INTO ${qualified} (ID, R, B) VALUES (4, NULL, b); END;`,
    ]) {
      const result = await driver.query(text);
      expect(result.error).toBeUndefined();
    }
  });

  afterAll(async () => {
    try {
      await driver.query(`DROP TABLE ${qualified} PURGE`);
    } finally {
      await driver.disconnect();
    }
  });

  const read = async (filters: FilterExpression[]) =>
    (await service.getPage(...scope, 1, 25, filters, null, false)).rows
      .map((row) => [Number(row.ID), row.B])
      .filter(([id]) => id !== 4);
  const readIds = async (filters: FilterExpression[]) =>
    (await service.getPage(...scope, 1, 25, filters, null, false)).rows.map(
      (row) => Number(row.ID),
    );

  it("matches an empty BLOB with eq 0x, and excludes it with neq 0x", async () => {
    expect(await read([{ column: "B", operator: "eq", value: "0x" }])).toEqual([
      [1, "0x"],
    ]);
    expect(await read([{ column: "B", operator: "neq", value: "0x" }])).toEqual(
      [[2, "0x01"]],
    );
    expect(await read([{ column: "B", operator: "is_not_null" }])).toEqual([
      [1, "0x"],
      [2, "0x01"],
    ]);
    // An empty BLOB reads as 0x under any filter, never as NULL.
    expect(
      await read([{ column: "B", operator: "neq", value: "0x01" }]),
    ).toEqual([[1, "0x"]]);
    expect(await read([{ column: "ID", operator: "eq", value: "1" }])).toEqual([
      [1, "0x"],
    ]);
    // A value too long for a RAW bind is bound as a BLOB.
    const long = `0x${"ab".repeat(3000)}`;
    expect(await read([{ column: "B", operator: "eq", value: long }])).toEqual(
      [],
    );
    expect(await read([{ column: "B", operator: "neq", value: long }])).toEqual(
      [
        [1, "0x"],
        [2, "0x01"],
      ],
    );
  });

  it("compares BLOBs longer than a RAW bind directly, and short ones as RAW", async () => {
    const long = `0x${"ab".repeat(3000)}`;
    const longOther = `0x${"ab".repeat(2999)}ac`;
    expect(
      await readIds([{ column: "B", operator: "eq", value: long }]),
    ).toEqual([4]);
    expect(
      await readIds([{ column: "B", operator: "neq", value: long }]),
    ).toEqual([1, 2]);
    expect(
      await readIds([{ column: "B", operator: "eq", value: longOther }]),
    ).toEqual([]);
    expect(
      await readIds([{ column: "B", operator: "neq", value: longOther }]),
    ).toEqual([1, 2, 4]);
    expect(
      await readIds([{ column: "B", operator: "eq", value: "0x01" }]),
    ).toEqual([2]);
    expect(
      await readIds([{ column: "B", operator: "neq", value: "0x01" }]),
    ).toEqual([1, 4]);
  });

  it("treats 0x on RAW as a value no RAW holds (Oracle stores it as NULL)", async () => {
    expect(await read([{ column: "R", operator: "eq", value: "0x" }])).toEqual(
      [],
    );
    expect(await read([{ column: "R", operator: "neq", value: "0x" }])).toEqual(
      [[1, "0x"]],
    );
  });
});
