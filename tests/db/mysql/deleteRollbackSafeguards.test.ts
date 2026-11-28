import { randomUUID } from "node:crypto";
import mysql from "mysql2/promise";
import { describe, expect, it } from "vitest";
import type { ConnectionManager } from "../../../src/extension/connectionManager";
import { MySQLDriver } from "../../../src/extension/dbDrivers/mysql";
import { TableMutationService } from "../../../src/extension/table/tableMutationService";
import { resolveAdminConnectionSeed } from "../../runtime/testRuntimeConfig";

describe("DELETE rollback safeguards (live MySQL)", () => {
  it.each([
    // Without rollback the per-row check could not undo a partial delete,
    // so the delete is refused while it is planned.
    ["MyISAM", /non-transactional MySQL engine MYISAM/],
    // Each selected row has to delete exactly one row; the missing one
    // rolls back the delete of the other.
    ["InnoDB", /Mutation affected 0 row\(s\); expected 1\./],
  ] as const)("preserves rows with a stale selection on %s", async (engine, refusal) => {
    const admin = await resolveAdminConnectionSeed("mysql");
    if (!admin) throw new Error("The MySQL admin connection is not configured");
    const database = `rapidb_delete_audit_${randomUUID().replaceAll("-", "")}`;
    const config = {
      ...admin,
      id: database,
      name: database,
      database,
    };
    const client = await mysql.createConnection({
      host: config.host,
      port: config.port,
      user: config.username,
      password: config.password,
    });
    const driver = new MySQLDriver(config);
    try {
      await client.query(`CREATE DATABASE \`${database}\``);
      await client.query(
        `CREATE TABLE \`${database}\`.items (id INT PRIMARY KEY) ENGINE=${engine}`,
      );
      await client.query(`INSERT INTO \`${database}\`.items VALUES (1)`);
      await driver.connect();
      const manager = {
        getDriver: () => driver,
        getConnection: () => config,
      } as unknown as ConnectionManager;
      const service = new TableMutationService(manager, {
        getColumns: () => driver.describeColumns(database, "", "items"),
      });
      const deleteStale = async () => {
        const plan = await service.prepareDeleteRowsPlan(
          config.id,
          database,
          "",
          "items",
          [{ id: 1 }, { id: 2 }],
        );
        if (!plan) throw new Error("Expected a delete plan");
        await service.executePreparedDeletePlan(plan);
      };
      await expect(deleteStale()).rejects.toThrow(refusal);
      const [rows] = await client.query(`SELECT * FROM \`${database}\`.items`);
      expect(rows).toEqual([{ id: 1 }]);
    } finally {
      try {
        await driver.disconnect();
      } finally {
        await client.query(`DROP DATABASE IF EXISTS \`${database}\``);
        await client.end();
      }
    }
  });
});
