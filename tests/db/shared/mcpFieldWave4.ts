import { join } from "node:path";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import type { StoredConnectionConfig } from "../../../src/extension/connectionManagerModels";
import { setMcpWriteConfirmation } from "../../../src/extension/mcp/mcpWriteConfirmation";
import { createProjectTempDir } from "../../runtime/tempDirectories";
import type { NativeSql, SqlEngineId } from "./mcpNativeSql";
import { buildProfile, type Profile, WRITE_TABLES } from "./mcpSqlMatrix";
import { type McpStack, startMcpStack } from "./mcpStack";

// Round M: what the fourth MCP field test found, on each SQL engine, through
// the real MCP stack and checked against the engine's own client.

// A statement that only reads and calls only built-in functions.
const BUILT_IN_READ: Record<SqlEngineId, string> = {
  postgres: "SELECT now(), current_database()",
  mysql: "SELECT NOW(), UUID(), DATABASE()",
  sqlite: "SELECT datetime('now'), random()",
  mssql: "SELECT SYSDATETIMEOFFSET(), GETDATE(), DB_NAME(), NEWID()",
  oracle: "SELECT SYSDATE, SYS_CONTEXT('USERENV','CURRENT_SCHEMA') FROM dual",
};

export function registerMcpFieldWave4(engine: SqlEngineId): void {
  describe(`MCP field test wave 4 on ${engine}`, () => {
    let profile: Profile;
    let native: NativeSql;
    let stack: McpStack;
    let writable: StoredConnectionConfig;
    let readOnly: StoredConnectionConfig;
    const tables = WRITE_TABLES[engine];
    const probe = () => profile.qualified("mcp_m_probe");
    const read = (args: Record<string, unknown>, id = writable.id) =>
      stack.call("read_table", {
        connectionId: id,
        database: profile.database,
        schema: profile.schema,
        ...args,
      });
    const write = (statement: string, id = writable.id) =>
      stack.call("execute_write", { connectionId: id, statement });

    beforeAll(async () => {
      const built = await buildProfile(
        engine,
        engine === "sqlite"
          ? join(
              await createProjectTempDir("db-sqlite", "mcp-wave4-"),
              "wave4.db",
            )
          : undefined,
      );
      profile = built.profile;
      native = built.native;
      writable = {
        ...profile.exposed,
        id: `${profile.exposed.id}-m-writable`,
        name: `Wave4 ${engine}`,
        mcpAccess: "readWrite",
      };
      readOnly = {
        ...profile.exposed,
        id: `${profile.exposed.id}-m-read`,
        name: `Wave4 read ${engine}`,
        mcpAccess: "readOnly",
      };
      await native.exec(tables.drop(probe()));
      await native.exec(tables.create(probe()));
      stack = await startMcpStack([writable, readOnly]);
      setMcpWriteConfirmation(async () => true);
    }, 300_000);

    afterAll(async () => {
      setMcpWriteConfirmation(undefined);
      await stack?.dispose();
      if (native) {
        await native.exec(tables.drop(probe())).catch(() => undefined);
        await native.close();
      }
    });

    it("refuses a typed filter value its column cannot read, and a reversed between, before anything runs (findings 2 and 6)", async () => {
      const id = profile.col("id");
      const reversed = await read({
        table: profile.name("pagination_rows"),
        filters: [{ column: id, operator: "between", value: ["12", "10"] }],
      });
      expect(reversed.data).toEqual({
        error: `[RapiDB Filter] Column ${id} between needs the lower bound first: "12" is greater than "10", so it would match nothing. Pass ["10", "12"].`,
      });

      const word = await read({
        table: profile.name("pagination_rows"),
        columns: [id],
        filters: [{ column: id, operator: "eq", value: "abc" }],
      });
      if (engine === "sqlite") {
        // SQLite keeps each value's type: the text is compared as stored.
        expect(word.isError).toBe(false);
        expect(word.data.rows).toEqual([]);
        expect(word.data.notes).toEqual([
          expect.stringContaining(
            `Column ${id} is integer, but SQLite stores any type in a column that is not STRICT: ["abc"] was compared as stored text`,
          ),
        ]);
      } else {
        expect(word.data).toEqual({
          error: `[RapiDB Filter] Column ${id} cannot compare "abc" with eq: it expects a number, such as 42 or -1.5.`,
        });
      }

      if (engine !== "sqlite") {
        const createdAt = profile.col("created_at");
        const date = await read({
          table: profile.name("pagination_rows"),
          filters: [{ column: createdAt, operator: "gt", value: "25/01/2025" }],
        });
        expect(date.isError).toBe(true);
        expect(String(date.data.error)).toMatch(
          new RegExp(
            `^\\[RapiDB Filter\\] Column ${createdAt} (cannot compare "25/01/2025" with gt: it expects a date and time|expects a valid Oracle temporal value)`,
          ),
        );
      }
    });

    it("refuses a read that calls only built-in functions, and points to the read tools on a connection without writes too (findings 4 and 15)", async () => {
      const statement = BUILT_IN_READ[engine];
      const pointer =
        engine === "mssql" || engine === "oracle"
          ? `Read data with read_table (run_query is not available for ${engine === "mssql" ? "SQL Server" : "Oracle"} in MCP). Nothing ran.`
          : "run it with run_query (or read rows with read_table). Nothing ran.";
      const refused = await write(statement);
      expect(refused.data.error).toContain(
        "execute_write runs only writes, and this statement only reads",
      );
      expect(refused.data.error).toContain(pointer);
      expect(refused.data).not.toHaveProperty("outcome");

      const noWrites = await write(statement, readOnly.id);
      expect(noWrites.data.error).toBe(
        `Connection "${readOnly.name}" is not enabled for MCP writes. This statement only reads${engine === "mssql" || engine === "oracle" ? ". " : ": "}${pointer}`,
      );
    });

    it("lists whether run_query and writes are available (description gaps)", async () => {
      const listed = await stack.call("list_connections");
      const runQuery = engine !== "mssql" && engine !== "oracle";
      expect(listed.data.connections).toEqual(
        expect.arrayContaining([
          expect.objectContaining({
            id: writable.id,
            runQuery,
            writes: true,
          }),
          expect.objectContaining({
            id: readOnly.id,
            runQuery,
            writes: false,
          }),
        ]),
      );
    });

    if (engine === "postgres" || engine === "mysql" || engine === "sqlite") {
      it("says why run_query text could not be classified, instead of calling it a write (finding 5)", async () => {
        for (const [query, reason] of [
          [
            "SELEKT 1",
            'it starts with "SELEKT", which is not a SQL statement keyword',
          ],
          [
            "SELECT 'abc",
            "it has an unterminated string, quoted name or comment, or quoting RapiDB cannot read reliably",
          ],
          ["-- nothing here", "it holds no statement, only spaces or comments"],
        ]) {
          for (const id of [writable.id, readOnly.id]) {
            const reply = await stack.call("run_query", {
              connectionId: id,
              query,
            });
            expect(reply.data, query).toEqual({
              error: `[RapiDB] run_query could not classify this text as a read: ${reason}. Check the syntax; nothing ran.`,
            });
          }
        }
        expect(
          (
            await stack.call("run_query", {
              connectionId: writable.id,
              query: "   ",
            })
          ).data,
        ).toEqual({
          error: '"query" is empty: it holds no statement. Nothing ran.',
        });
      });
    }

    if (engine === "postgres" || engine === "mssql" || engine === "oracle") {
      it("answers a schema that does not exist with a pointer to list_schemas (finding 9)", async () => {
        const missing =
          engine === "oracle" ? "NO_SUCH_SCHEMA_M" : "no_such_schema_m";
        const error = `Schema "${missing}" was not found in database "${profile.database}". Use list_schemas to see the available schema names.`;
        expect(
          (
            await stack.call("list_objects", {
              connectionId: writable.id,
              database: profile.database,
              schema: missing,
            })
          ).data,
        ).toEqual({ error });
        for (const tool of ["describe_table", "read_table"]) {
          expect(
            (
              await stack.call(tool, {
                connectionId: writable.id,
                database: profile.database,
                schema: missing,
                table: profile.name("pagination_rows"),
              })
            ).data,
            tool,
          ).toEqual({ error });
        }
        // An existing schema answers as before.
        expect(
          (
            await stack.call("list_objects", {
              connectionId: writable.id,
              database: profile.database,
              schema: profile.schema,
            })
          ).isError,
        ).toBe(false);
      });
    }

    if (engine === "oracle") {
      it("reads an empty CLOB, NCLOB and BLOB as empty, not null, and NUMBER and BINARY_DOUBLE as numbers (findings 1 and 17)", async () => {
        const lobs = profile.qualified("mcp_m_lobs");
        await native.exec(
          `BEGIN EXECUTE IMMEDIATE 'DROP TABLE ${lobs.replace(/'/g, "''")}'; EXCEPTION WHEN OTHERS THEN IF SQLCODE != -942 THEN RAISE; END IF; END;`,
        );
        await native.exec(
          `CREATE TABLE ${lobs} (ID NUMBER(10) PRIMARY KEY, C CLOB, N NCLOB, B BLOB, D BINARY_DOUBLE, BARE NUMBER)`,
        );
        try {
          await native.exec(
            `INSERT INTO ${lobs} VALUES (1, EMPTY_CLOB(), EMPTY_CLOB(), EMPTY_BLOB(), 1.5, 4)`,
          );
          await native.exec(
            `INSERT INTO ${lobs} VALUES (2, NULL, NULL, NULL, NULL, 2.5)`,
          );
          await native.exec(
            `INSERT INTO ${lobs} VALUES (3, TO_CLOB('text'), TO_NCLOB('ü'), HEXTORAW('4869'), -0.25, 12345678901234567890)`,
          );
          const page = await read({
            table: "MCP_M_LOBS",
            sort: { column: "ID", direction: "asc" },
          });
          expect(page.isError, page.text).toBe(false);
          expect(page.data.rows).toEqual([
            [1, "", "", "0x", 1.5, 4],
            [2, null, null, null, null, "2.5"],
            [3, "text", "ü", "0x4869", -0.25, "12345678901234567890"],
          ]);
          // The filters agree with what is shown, as Oracle's IS NULL does.
          for (const [operator, ids] of [
            ["is_null", [2]],
            ["is_not_null", [1, 3]],
          ] as const) {
            for (const name of ["C", "N", "B"]) {
              const filtered = await read({
                table: "MCP_M_LOBS",
                columns: ["ID"],
                sort: { column: "ID", direction: "asc" },
                filters: [{ column: name, operator }],
              });
              expect(filtered.data.rows, `${name} ${operator}`).toEqual(
                ids.map((id) => [id]),
              );
            }
          }
          const native2 = await native.rows(
            `SELECT ID FROM ${lobs} WHERE C IS NULL ORDER BY ID`,
          );
          expect(native2.map((row) => Number(row.id))).toEqual([2]);
          // Bytes that are not hex are refused before Oracle answers ORA-06553.
          expect(
            (
              await read({
                table: "MCP_M_LOBS",
                filters: [{ column: "B", operator: "eq", value: "0xZZ" }],
              })
            ).data,
          ).toEqual({
            error:
              '[RapiDB Filter] Column B cannot compare "0xZZ" with eq: it expects bytes as 0x followed by hexadecimal digits, two per byte (such as 0x48656c6c6f).',
          });
        } finally {
          await native.exec(`DROP TABLE ${lobs} PURGE`).catch(() => undefined);
        }
      });

      it("says when a script left a transaction open that RapiDB committed, and that a refused DROP changed nothing (findings 12 and 13)", async () => {
        const reply = await write(
          `SAVEPOINT mcp_m_a;\nINSERT INTO ${probe()} (ID, NOTE) VALUES (31, 'open')`,
        );
        expect(reply.data).toMatchObject({ outcome: "applied" });
        expect(reply.data.notes).toEqual(
          expect.arrayContaining([
            "The script left a transaction open (its last changes were not followed by COMMIT or ROLLBACK). Oracle scripts are committed at the end, so RapiDB committed them.",
          ]),
        );
        expect(
          await native.rows(`SELECT NOTE FROM ${probe()} WHERE ID = 31`),
        ).toEqual([{ note: "open" }]);
        // A plain INSERT is committed too, without the note.
        const plain = await write(
          `INSERT INTO ${probe()} (ID, NOTE) VALUES (32, 'plain')`,
        );
        expect(plain.data.notes ?? []).not.toEqual(
          expect.arrayContaining([
            expect.stringContaining("left a transaction open"),
          ]),
        );

        const parent = profile.qualified("mcp_m_parent");
        const child = profile.qualified("mcp_m_child");
        await native.exec(`CREATE TABLE ${parent} (ID NUMBER PRIMARY KEY)`);
        try {
          await native.exec(
            `CREATE TABLE ${child} (ID NUMBER PRIMARY KEY, PARENT_ID NUMBER REFERENCES ${parent}(ID))`,
          );
          const refused = await write(`DROP TABLE ${parent}`);
          expect(refused.data).toMatchObject({
            outcome: "failed",
            note: "The database reported this error. Nothing took effect: Oracle rolled the statement back, and nothing ran before it.",
          });
          expect(String(refused.data.error)).toMatch(/^ORA-02449/);
          expect(
            await native.rows(
              "SELECT table_name AS name FROM user_tables WHERE table_name = 'MCP_M_PARENT'",
            ),
          ).toEqual([{ name: "MCP_M_PARENT" }]);
        } finally {
          await native.exec(`DROP TABLE ${child} PURGE`).catch(() => undefined);
          await native
            .exec(`DROP TABLE ${parent} PURGE`)
            .catch(() => undefined);
        }
      });
    }

    if (engine === "mysql") {
      it("says that a failed DDL statement changed nothing, and reads true and false on TINYINT(1) (findings 12 and 17)", async () => {
        await native.exec(
          `INSERT INTO ${probe()} (id, note) VALUES (41, 'a longer note')`,
        );
        const before = await native.rows(
          "SELECT COLUMN_TYPE AS t FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = 'rapidb_mysql_db' AND TABLE_NAME = 'mcp_m_probe' AND COLUMN_NAME = 'note'",
        );
        const shrink = await write(
          `ALTER TABLE ${probe()} MODIFY note VARCHAR(2) NOT NULL`,
        );
        expect(shrink.data).toMatchObject({
          outcome: "failed",
          note: "The database reported this error. Nothing took effect: MySQL DDL statements are atomic, so the failing one changed nothing, and nothing before it in this script committed.",
        });
        expect(
          await native.rows(
            "SELECT COLUMN_TYPE AS t FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = 'rapidb_mysql_db' AND TABLE_NAME = 'mcp_m_probe' AND COLUMN_NAME = 'note'",
          ),
        ).toEqual(before);

        const flags = profile.qualified("mcp_m_flags");
        await native.exec(`DROP TABLE IF EXISTS ${flags}`);
        await native.exec(
          `CREATE TABLE ${flags} (id INT PRIMARY KEY, active TINYINT(1) NOT NULL)`,
        );
        try {
          await native.exec(
            `INSERT INTO ${flags} VALUES (1, 1), (2, 0), (3, 1)`,
          );
          for (const [value, ids] of [
            ["true", [1, 3]],
            ["FALSE", [2]],
            ["1", [1, 3]],
          ] as const) {
            const page = await read({
              table: "mcp_m_flags",
              columns: ["id"],
              sort: { column: "id", direction: "asc" },
              filters: [{ column: "active", operator: "eq", value }],
            });
            expect(page.data.rows, value).toEqual(ids.map((id) => [id]));
          }
        } finally {
          await native.exec(`DROP TABLE IF EXISTS ${flags}`);
        }
      });
    }

    if (engine === "postgres") {
      it("says a single statement with a backslash in a string was rolled back, and ends materialized-view DDL with one semicolon (findings 12 and 17)", async () => {
        const reply = await write(
          `INSERT INTO ${probe()} (id, note) VALUES (51, 'C:\\temp\\${"x".repeat(60)}')`,
        );
        expect(reply.data).toMatchObject({
          outcome: "failed",
          note: "The database reported this error. PostgreSQL rolled back the transactional changes. Non-transactional effects such as sequence advances or writes through dblink are not undone.",
        });
        expect(String(reply.data.error)).toMatch(/value too long/);

        await native.exec(
          'CREATE MATERIALIZED VIEW "rapidb_test"."mcp_m_matview" AS SELECT 1 AS n',
        );
        try {
          const described = await stack.call("describe_table", {
            connectionId: writable.id,
            database: profile.database,
            schema: profile.schema,
            table: "mcp_m_matview",
            includeDdl: true,
          });
          expect(String(described.data.ddl)).toMatch(/[^;];$/);
          expect(String(described.data.ddl)).not.toContain(";;");
        } finally {
          await native.exec(
            'DROP MATERIALIZED VIEW IF EXISTS "rapidb_test"."mcp_m_matview"',
          );
        }
      });
    }

    if (engine === "mssql") {
      it("describes the primary key and indexes in the DDL, refuses gt on bit, and does not describe a procedure as a missing table (findings 14 and 17)", async () => {
        const table = profile.qualified("mcp_m_ddl");
        await native.exec(`DROP TABLE IF EXISTS ${table}`);
        await native.exec(
          `CREATE TABLE ${table} (id INT NOT NULL CONSTRAINT PK_mcp_m_ddl PRIMARY KEY, name NVARCHAR(40) NULL, active BIT NOT NULL)`,
        );
        await native.exec(`CREATE INDEX ix_mcp_m_ddl_name ON ${table} (name)`);
        await native.exec(
          "CREATE OR ALTER PROCEDURE [rapidb_test].[mcp_m_proc] AS SELECT 1 AS n",
        );
        try {
          const described = await stack.call("describe_table", {
            connectionId: writable.id,
            database: profile.database,
            schema: profile.schema,
            table: "mcp_m_ddl",
            includeDdl: true,
          });
          expect(String(described.data.ddl)).toContain(
            "CONSTRAINT [PK_mcp_m_ddl] PRIMARY KEY CLUSTERED ([id])",
          );
          expect(String(described.data.ddl)).toContain(
            "CREATE NONCLUSTERED INDEX [ix_mcp_m_ddl_name] ON [rapidb_test].[mcp_m_ddl] ([name]);",
          );
          expect(
            (
              await read({
                table: "mcp_m_ddl",
                filters: [{ column: "active", operator: "gt", value: "0" }],
              })
            ).data,
          ).toEqual({
            error:
              "[RapiDB Filter] Column active (integer) does not support gt. Allowed operators: eq, neq.",
          });
          expect(
            (
              await stack.call("describe_table", {
                connectionId: writable.id,
                database: profile.database,
                schema: profile.schema,
                table: "mcp_m_proc",
              })
            ).data,
          ).toEqual({
            error: `"mcp_m_proc" in database "${profile.database}", schema "${profile.schema}" is a procedure, not a table or view: describe_table and read_table take tables and views (list_objects with "type" lists them).`,
          });
        } finally {
          await native.exec(
            "DROP PROCEDURE IF EXISTS [rapidb_test].[mcp_m_proc]",
          );
          await native.exec(`DROP TABLE IF EXISTS ${table}`);
        }
      });

      it("says when a script turned XACT_ABORT off (finding 14)", async () => {
        await native.exec(
          `INSERT INTO ${probe()} (id, note) VALUES (61, 'first')`,
        );
        const reply = await write(
          `SET XACT_ABORT OFF; BEGIN TRANSACTION; INSERT INTO ${probe()} (id, note) VALUES (62, 'kept'); INSERT INTO ${probe()} (id, note) VALUES (61, 'duplicate'); COMMIT TRANSACTION;`,
        );
        expect(reply.data).toMatchObject({ outcome: "partial" });
        expect(String(reply.data.error)).toContain(
          "Statements of the script changed data that no rollback undid (outside a transaction, or in one that was committed), and that stays.",
        );
        expect(String(reply.data.error)).toContain(
          "The script sets XACT_ABORT OFF: after a run-time error SQL Server went on with the batch",
        );
        expect(
          await native.rows(`SELECT note FROM ${probe()} WHERE id = 62`),
        ).toEqual([{ note: "kept" }]);
      });
    }

    if (engine === "sqlite") {
      it("describes real constraint names only, triggers and partial-index conditions, and an untyped view column as unknown (finding 17)", async () => {
        await native.exec(
          "CREATE TABLE IF NOT EXISTS mcp_m_items (id INTEGER PRIMARY KEY, parent_id INTEGER REFERENCES pagination_rows(id), price INTEGER, CONSTRAINT price_positive CHECK (price > 0), CHECK (price < 1000000))",
        );
        await native.exec(
          "CREATE INDEX IF NOT EXISTS ix_mcp_m_expensive ON mcp_m_items (price) WHERE price > 500",
        );
        await native.exec(
          "CREATE TRIGGER IF NOT EXISTS mcp_m_no_delete BEFORE DELETE ON mcp_m_items BEGIN SELECT RAISE(ABORT, 'append-only'); END",
        );
        await native.exec(
          "CREATE VIEW IF NOT EXISTS mcp_m_counts AS SELECT parent_id, COUNT(*) AS n FROM mcp_m_items GROUP BY parent_id",
        );
        const described = await stack.call("describe_table", {
          connectionId: writable.id,
          database: "main",
          schema: "main",
          table: "mcp_m_items",
        });
        expect(described.data.constraints).toEqual([
          { name: null, kind: "primary_key", columns: ["id"] },
          {
            name: null,
            kind: "foreign_key",
            columns: ["parent_id"],
            referencedSchema: "main",
            referencedTable: "pagination_rows",
            referencedColumns: ["id"],
          },
          {
            name: "price_positive",
            kind: "check",
            columns: [],
            checkExpression: "price > 0",
          },
          {
            name: null,
            kind: "check",
            columns: [],
            checkExpression: "price < 1000000",
          },
        ]);
        expect(described.data.foreignKeys).toEqual([
          expect.objectContaining({
            constraintName: null,
            column: "parent_id",
          }),
        ]);
        expect(described.data.indexes).toEqual([
          {
            name: "ix_mcp_m_expensive",
            columns: ["price"],
            unique: false,
            primary: false,
            partial: true,
            predicate: "price > 500",
          },
        ]);
        expect(described.data.triggers).toEqual([
          { name: "mcp_m_no_delete", timing: "before", events: ["delete"] },
        ]);
        const view = await stack.call("describe_table", {
          connectionId: writable.id,
          database: "main",
          schema: "main",
          table: "mcp_m_counts",
        });
        expect(view.data.columns).toEqual([
          expect.objectContaining({ name: "parent_id", type: "integer" }),
          expect.objectContaining({ name: "n", type: "unknown" }),
        ]);
      });
    }
  });
}
