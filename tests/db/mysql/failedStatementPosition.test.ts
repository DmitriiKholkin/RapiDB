import { describe, expect, it } from "vitest";
import { resolveConnectionSeed } from "../../runtime/testRuntimeConfig";
import { createDriver } from "../../support/liveDbHarness";

// MySQL sends each statement of a script as a request of its own, so a
// result that carries an error names the statement that failed: a single
// statement that fails after its columns came is that statement, not the
// one after it.
describe("mysql failed statement position", () => {
  it("names the statement that failed after returning results", async () => {
    const config = await resolveConnectionSeed("mysql");
    const driver = createDriver("mysql", config);
    await driver.connect();
    try {
      const recursion =
        "WITH RECURSIVE seq(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM seq WHERE n<1002) SELECT n FROM seq";
      const missing = `SELECT 1 AS one; SELECT * FROM failed_statement_missing_${process.pid}`;
      for (const options of [
        { readOnly: true, hardCap: 50 },
        { readOnly: true },
      ]) {
        const label = JSON.stringify(options);
        if (options.hardCap !== undefined) {
          const single = await driver.query(recursion, undefined, options);
          expect(single.error, label).toMatch(/Recursive query aborted/);
          expect(single.failedStatement, label).toEqual({ number: 1, of: 1 });
        }
        const script = await driver.query(missing, undefined, options);
        expect(script.error, label).toMatch(/doesn't exist/);
        expect(script.failedStatement, label).toEqual({ number: 2, of: 2 });
      }
    } finally {
      await driver.disconnect();
    }
  });
});
