import { expect, it } from "vitest";
import {
  resolveAdminConnectionSeed,
  resolveConnectionSeed,
} from "../../runtime/testRuntimeConfig";
import { createDriver } from "../../support/liveDbHarness";

it("recreates table constraints in the current database with their trust and enabled state", async () => {
  const config = await resolveConnectionSeed("mssql");
  const adminConfig = await resolveAdminConnectionSeed("mssql");
  if (!config.database || !adminConfig)
    throw new Error("Missing SQL Server database or admin fixture.");
  const driver = createDriver("mssql", config);
  const destination = createDriver("mssql", {
    ...adminConfig,
    database: "tempdb",
  });
  const parent = `HK_ddl_parent_${process.pid}`;
  const child = `HK_ddl_child_${process.pid}`;
  const fk = `HK_ddl_fk_${process.pid}`;
  const check = `HK_ddl_ck_${process.pid}`;
  await driver.connect();
  try {
    const setup = await driver.query(`
      CREATE TABLE dbo.${parent} (id int PRIMARY KEY);
      CREATE TABLE dbo.${child} (parent_id int, amount int);
      ALTER TABLE dbo.${child} ADD CONSTRAINT ${fk} FOREIGN KEY (parent_id) REFERENCES [${config.database}].dbo.${parent} (id) ON DELETE CASCADE NOT FOR REPLICATION;
      ALTER TABLE dbo.${child} NOCHECK CONSTRAINT ${fk};
      ALTER TABLE dbo.${child} WITH NOCHECK ADD CONSTRAINT ${check} CHECK NOT FOR REPLICATION (amount > 0);
    `);
    expect(setup.error).toBeUndefined();
    const standalone = await driver.getConstraintDDL(
      config.database,
      "dbo",
      child,
      fk,
      "foreign_key",
    );
    expect(standalone).toBe(
      `ALTER TABLE [${config.database}].[dbo].[${child}] WITH NOCHECK ADD CONSTRAINT [${fk}] FOREIGN KEY ([parent_id]) REFERENCES [${config.database}].[dbo].[${parent}] ([id]) ON DELETE CASCADE NOT FOR REPLICATION;\nALTER TABLE [${config.database}].[dbo].[${child}] NOCHECK CONSTRAINT [${fk}];`,
    );
    const ddl = await driver.getCreateTableDDL(config.database, "dbo", child);
    expect(ddl).toContain(
      `ALTER TABLE [dbo].[${child}] WITH NOCHECK ADD CONSTRAINT [${fk}] FOREIGN KEY ([parent_id]) REFERENCES [dbo].[${parent}] ([id]) ON DELETE CASCADE NOT FOR REPLICATION;`,
    );
    expect(ddl).toContain(
      `ALTER TABLE [dbo].[${child}] NOCHECK CONSTRAINT [${fk}];`,
    );
    expect(ddl).toMatch(
      new RegExp(
        `ALTER TABLE \\[dbo\\]\\.\\[${child}\\] WITH NOCHECK ADD CONSTRAINT \\[${check}\\] CHECK NOT FOR REPLICATION .*amount.*>.*0`,
      ),
    );
    expect(ddl).not.toContain(`[${config.database}].`);
    expect(
      await driver.getConstraintDDL(
        config.database,
        "dbo",
        child,
        check,
        "check",
      ),
    ).toContain(
      `ALTER TABLE [${config.database}].[dbo].[${child}] WITH NOCHECK ADD CONSTRAINT [${check}] CHECK NOT FOR REPLICATION `,
    );

    await destination.connect();
    await destination.query(`CREATE TABLE dbo.${parent} (id int PRIMARY KEY)`);
    expect((await destination.query(ddl)).error).toBeUndefined();
    const state = await destination.query(`
      SELECT name, CAST(is_disabled AS int), CAST(is_not_trusted AS int), CAST(is_not_for_replication AS int)
      FROM sys.foreign_keys WHERE name = '${fk}'
      UNION ALL
      SELECT name, CAST(is_disabled AS int), CAST(is_not_trusted AS int), CAST(is_not_for_replication AS int)
      FROM sys.check_constraints WHERE name = '${check}';
    `);
    expect(state.rows).toEqual(
      expect.arrayContaining([
        { __col_0: fk, __col_1: 1, __col_2: 1, __col_3: 1 },
        { __col_0: check, __col_1: 0, __col_2: 1, __col_3: 1 },
      ]),
    );
  } finally {
    const cleanup = `DROP TABLE IF EXISTS dbo.${child}; DROP TABLE IF EXISTS dbo.${parent};`;
    await Promise.all([
      driver.query(cleanup).finally(() => driver.disconnect()),
      destination.isConnected()
        ? destination.query(cleanup).finally(() => destination.disconnect())
        : destination.disconnect(),
    ]);
  }
});

it("recreates a user-named DEFAULT constraint under its own name", async () => {
  const config = await resolveConnectionSeed("mssql");
  if (!config.database) throw new Error("Missing SQL Server database fixture.");
  const driver = createDriver("mssql", config);
  const table = `qa_fix_df_${process.pid}`;
  const copy = `qa_fix_df_copy_${process.pid}`;
  const named = `qa_fix_df_note_${process.pid}`;
  await driver.connect();
  try {
    const setup = await driver.query(
      `CREATE TABLE dbo.${table} (note nvarchar(50) NOT NULL CONSTRAINT ${named} DEFAULT N'dflt', tag int DEFAULT 1)`,
    );
    expect(setup.error).toBeUndefined();
    const ddl = await driver.getCreateTableDDL(config.database, "dbo", table);
    expect(ddl).toContain(
      `[note] nvarchar(50) NOT NULL CONSTRAINT [${named}] DEFAULT (N'dflt')`,
    );
    expect(ddl).toMatch(/\[tag\] int DEFAULT \(\(1\)\)/);

    expect(
      (await driver.query(`DROP TABLE dbo.${table}`)).error,
    ).toBeUndefined();
    const recreated = await driver.query(
      ddl.split(`[${table}]`).join(`[${copy}]`),
    );
    expect(recreated.error).toBeUndefined();
    const defaults = await driver.query(`
      SELECT c.name, CAST(dc.is_system_named AS int), dc.name
      FROM sys.default_constraints dc
      JOIN sys.columns c ON c.object_id = dc.parent_object_id AND c.column_id = dc.parent_column_id
      WHERE dc.parent_object_id = OBJECT_ID('dbo.${copy}')
      ORDER BY c.name`);
    expect(defaults.rows).toEqual([
      { __col_0: "note", __col_1: 0, __col_2: named },
      expect.objectContaining({ __col_0: "tag", __col_1: 1 }),
    ]);
  } finally {
    await driver
      .query(
        `DROP TABLE IF EXISTS dbo.${copy}; DROP TABLE IF EXISTS dbo.${table};`,
      )
      .finally(() => driver.disconnect());
  }
});
