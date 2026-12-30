# Changelog

## 0.1.21 (2026-12-30)

RapiDB starts and loads tables much faster, and many problems with editing data, lost connections and unclear messages are fixed.

### Faster

- **Startup:** RapiDB loads in about 40 ms instead of 370 ms. Table Viewer and ERD tabs open in about 40 ms instead of 250 ms.
- **Paging:** the next page of a table takes 1 request instead of 6 on PostgreSQL and 8 on MySQL, 2 instead of 8 on SQL Server, and 3 instead of 12 on Oracle.
- **Large schemas:** the Explorer shows table names almost at once, ERD diagrams load several times faster, and autocomplete no longer slows down.
- **Large results:** a plain `SELECT * FROM table` can stop at the row limit instead of reading the whole table. Wide grids respond faster, and background tabs use less memory.
- **Edits:** saving many rows at once is faster on SQL databases and Elasticsearch.
- **DynamoDB:** filtered tables need far fewer requests.

### Changed

- On SQL databases and MongoDB, the total number of rows is kept while you change pages. Use **Refresh** to update it after changes made elsewhere.
- When a plain `SELECT` stops at the row limit, the total is not shown. Use `SELECT COUNT(*)` if you need it. See the [usage notes](https://github.com/DmitriiKholkin/RapiDB/blob/main/docs/usage-notes.md#results-and-exports).
- Oracle: session settings, package variables and temporary table rows no longer carry over between runs. Put statements that depend on them in one script. Temporary tables are read-only in the Table Viewer.
- **Equals** and **Not equal** on floating-point columns compare exactly instead of also matching nearby numbers.
- MongoDB and Elasticsearch `_id` and DynamoDB keys are read-only in existing rows.
- An export stops with a message instead of silently leaving out a column that the grid does not know.
- Text can no longer be dragged into the SQL editor or a cell from outside, because it arrived damaged. Use copy and paste.
- Very large SQL texts are no longer formatted, because this could crash RapiDB's tabs.

### Fixes

**Table Viewer**

- Text typed in a filter or a cell is no longer lost or reordered while rows load or a paste arrives.
- Unsaved edits stay with their rows after a failed page load or a reconnect.
- Messages say more exactly whether a change was saved, refused or never sent.
- The grid notices columns that another program renamed or dropped. A delete is refused if a column was added after the rows were loaded.
- New rows are inserted in the order you added them.
- Tables with an empty column name open, and a page that is too large shows an error instead of loading for ever.

**Query editor**

- **Run** and **Apply** wait for a paste or cut that is still in progress.
- Shortcuts in the Find and Replace boxes no longer run or format the SQL.
- **Run** is blocked with "outcome is unknown" less often after a failed read or a write that was never sent.
- A formatting error is one line instead of hundreds.

**Connections and exports**

- Disconnecting ends running operations within about a second on Oracle, PostgreSQL and Elasticsearch.
- PostgreSQL: **Stop** repeats its request until the server confirms it, and sends it encrypted on TLS connections.
- MySQL no longer hangs on a connection that the network dropped while it was idle.
- Settings and locks left by a trigger during a table edit no longer affect later queries.
- An export that ends because of a lost connection says so.

**PostgreSQL**

- **Add Row** works in tables without a primary key for most column types.
- Domain, `inet`, `xml`, `money` and `interval` values are saved and checked correctly. Values that would be cut or rounded are refused.

**MySQL and MariaDB**

- Rows with `ZEROFILL`, `BIT` or `YEAR` keys can be deleted, and zero dates can be corrected.
- `SET` and `ENUM` values are accepted in any order and letter case that the server accepts.
- **Show DDL** gives a statement that runs, also for partitioned tables.

**SQL Server**

- **Show DDL** keeps constraint names, type schemas, `SPARSE`, `DESC` keys and XML schema collections.
- With `SET NOCOUNT ON`, the affected row count is shown as unavailable instead of 0.

**Oracle**

- Formatted packages and triggers stay valid, and scripts that end with a comment run.
- Query results keep exact numbers in JSON, microseconds and time zone offsets in more cases. BC dates are shown with a minus sign.
- `NaN`, infinity and negative time zone offsets can be saved.
- A repeated `RENAME` in a script runs every time.

**SQLite**

- RapiDB notices when an open database file was replaced or deleted, and does not report edits to the old file as saved.
- Numbers in columns without a type are stored as numbers, and `0x...` in `BINARY` and similar columns as bytes.
- **Reconnect** and **Refresh** work after a stopped query.

**MongoDB**

- Rows of time series collections, and documents with number-like keys in any order, can be deleted. Such documents can be edited too.
- CSV export writes the values that the grid shows. Collections with large documents open.
- Extended JSON typed into a cell is refused with a hint, instead of being stored as an ordinary object.

**Redis, Elasticsearch and DynamoDB**

- Redis: a prefix with more than 5,000 keys opens, so that you can filter it by key. Scores that would be rounded are refused.
- Elasticsearch: numbers keep the spelling you typed, and a document dropped by an ingest pipeline is no longer reported as saved.
- DynamoDB: slow requests over SSH no longer break the connection. Invalid filter and set values are refused with a reason.

**MCP and read-only connections**

- Write results are more accurate when a trigger, a script or a time limit stops a write.
- More server functions that change data or read server files are refused.
- Cancelling a read of a SQLite file stops it at once.

## 0.1.20 (2026-12-12)

### New: let AI agents read your databases (MCP)

RapiDB now includes a local MCP server. GitHub Copilot and other MCP clients can browse schemas, read table data and run supported read-only queries on the connections you choose.

- **Off by default.** Nothing runs until you turn on `rapidb.mcp.enabled`. The server listens on `127.0.0.1` only, needs a secret token and never starts in an untrusted workspace.
- **Opt in per connection.** In **Edit Connection**, set **MCP access** to **Read-only** or **Read and write**. All other connections stay invisible to agents.
- **Writes need your review.** On a **Read and write** connection, an agent can ask to run a statement that changes data. It runs only after you open **Review Request**, read the full statement in its review tab and choose **Run Once**.
- **Status bar item** with the server state, the number of connections open to MCP, and the actions Copy MCP Config, Reset MCP Token and Open MCP Settings.

See the [MCP usage notes](https://github.com/DmitriiKholkin/RapiDB/blob/main/docs/usage-notes.md#mcp-server-for-ai-agents) to set it up.

### Also new

- Read-only SQL Server and Oracle connections can run one supported `SELECT` per run in the query editor.
- Exact text, typed and NULL-aware column filters in the Table Viewer.
- When a connection drops, RapiDB says why in plain words, and Table Viewer tabs stay open with their rows and unsaved edits.
- Connection icons follow your theme color, and a dot marks connected connections.
- The extension log has its own channel: **Output › RapiDB**.

### Fixes

- Query results say truthfully what happened: which statement of a script failed, what the earlier statements did, and when the outcome is unknown. A failed SQL Server `GO` batch is named, with a note that later batches did not run.
- Table Viewer writes the server refused are reported as not executed and can be applied again. An Elasticsearch delete hit by a version conflict is reported as a changed row.
- `GENERATED ALWAYS` identity columns in PostgreSQL and Oracle are read-only in the grid.
- MongoDB results say when they were cut and why.
- Security fixes: connection settings writes are coordinated across windows, saved credentials are bound to their connection target, and dependencies are updated.
- SQLite now uses better-sqlite3 13, downloaded on demand from the npm registry and verified against pinned checksums.
- The **Learn how to use RapiDB** link in the empty Database Explorer now opens the project page.

## 0.1.19 (2026-11-10)

- Release process fix for Marketplace publishing. No changes in the extension.

## 0.1.18 (2026-11-10)

### New

- After an update, RapiDB asks once for a review or a bug report. Turn it off with `rapidb.feedbackPrompt.disabled`.
- New README for the Marketplace with fresh screenshots.

### Fixes

- Safer table edits: a single-row `UPDATE` must change exactly one row, writes rolled back by the server are reported as not executed, and an unknown outcome is never shown as success.
- Stopping a query keeps its outcome honest and restores SQL and table drafts after a reconnect.
- Read-only connections block more ways to write, and RapiDB recognizes destructive statements more reliably before running them.
- SQLite queries run in a separate worker with deadlines, so a long query no longer blocks the editor.
- SQL Server sessions are isolated; MongoDB, Elasticsearch and DynamoDB requests are checked before writes.
- Redis key scans are stable and can be cancelled; Redis numbers keep their precision.
- Oracle keeps the case of catalog identifiers; MySQL checks spatial SRIDs.
- Connection secrets, TLS and SSH tunnels are handled more safely; secrets in connection URIs are protected.
- Exports no longer hang or get cut silently.
- Vulnerable dependencies updated, and the VSIX is packaged from an explicit allowlist.

## 0.1.17 (2026-09-22)

### New

- Better text cell editing and clipboard handling in the Table Viewer.

### Fixes

- Connections and their secrets are saved more reliably.
- Table writes report their outcome more reliably across engines.
- In an untrusted workspace, RapiDB works in limited mode: it does not download the native SQLite runtime.

## 0.1.16 (2026-09-09)

### Fixes

- More reliable data workflows: SQL parameter placeholders, PostgreSQL, MySQL, SQLite and DynamoDB writes, ERD and exports.

## 0.1.15 (2026-09-09)

- Republished 0.1.14. No changes in the extension.

## 0.1.14 (2026-07-14)

### New

- Add up to 100 draft rows at once in the Table Viewer.
- Cancel a running connection test.

### Fixes

- Stored secrets are always found, whatever the Secret Storage setting.
- The connection tree refreshes when `settings.json` is edited outside RapiDB.
- Paste into draft rows works on tables without a primary key; arrow keys move the right way in draft rows.

## 0.1.13 (2026-06-30)

### Fixes

- Scrolling in the table grid.
- A race when **Refresh All** and **Disconnect All** are used quickly one after another.
- Context menus no longer overflow the window; the password storage toggle works.

## 0.1.12 (2026-06-26)

### New

- Numbers inside JSON and array values keep their full precision.
- The schema tree remembers which nodes were expanded; keyboard navigation scrolls to the selected cell.

### Fixes

- Edits of date and time columns no longer fail a post-update check.
- Webview state and secrets survive switching tabs.

## 0.1.11 (2026-06-16)

### New

- The Table Viewer shows how long the query took.
- Exports follow the column order and sort, and skip collapsed columns.
- `rapidb.queryHistoryLimit` set to `0` turns history off; `rapidb.queryRowLimit` can go down to 10.

### Fixes

- Copy and paste in the grid: ranges with `money` values, sorted and reordered columns, collapsed columns, and empty strings no longer pasted as NULL.
- Oracle date-only values and timestamp previews.
- Column drag and cell selection in the grid.

## 0.1.10 (2026-06-11)

### New

- More Table Viewer features, with copy and paste of cells.

### Fixes

- Connecting no longer triggers **Disconnect All** by mistake.

## 0.1.9 (2026-06-05)

### New

- Undo and redo of changes in the Table Viewer.

### Fixes

- The ERD keeps its state when you switch tabs.
- SQLite `PRAGMA` queries and the ERD for SQLite.
- SQLite runtime builds for Windows.

## 0.1.8 (2026-06-03)

### New

- Advanced TLS settings.
- **Show connected only** mode in the connection tree.

### Fixes

- SSH and TLS settings; database icons.

## 0.1.7 (2026-06-01)

### New

- SSH tunnels for database connections.
- Read-only connections.
- Correct paging in the Table Viewer.
- Export of table data from the Table Viewer.
- A dialog for structured cell values (JSON, arrays and similar).
- Rename and delete connection folders, and drag connections between them.
- A color for each connection.
- `rapidb.skipTableMutationPreview` to skip the change preview.
- Filters for binary, spatial and interval columns.
- SQLite WAL mode, and the SQLite runtime installed on demand.
- Better support for Oracle DDL, Elasticsearch API keys, DynamoDB and MongoDB filters.

## 0.1.6 (2026-05-21)

### New

- Experimental NoSQL support: MongoDB, Redis, Elasticsearch and DynamoDB.
- Query editor formatting options, and PartiQL support for DynamoDB.
- Status banners and a toolbar in the Table Viewer.
- Elasticsearch credentials are kept in Secret Storage.

## 0.1.5 (2026-05-06)

### New

- ERD diagrams.
- The schema window is replaced by a nested tree with more information about database objects.
- Foreign key support in the table and query views.
- Draft column filters.

## 0.1.4 (2026-05-01)

### New

- Configurable connection and operation timeouts.
- Loading indicators in the query editor and schema views.

## 0.1.3 (2026-04-27)

### New

- Passwords are stored safely.
- Better schema-aware SQL completion.
- Exact numeric values in SQL previews for SQL Server, MySQL, Oracle and PostgreSQL.
- Time and datetime `in` filters for SQLite.
- Redesigned connection form.

### Fixes

- Many fixes across all drivers, with lower load on the database.

## 0.1.2 (2026-03-30)

### Fixes

- Binary values in SQL Server and MySQL.

## 0.1.1 (2026-03-30)

- Republished 0.1.0. No changes in the extension.

## 0.1.0 (2026-03-30)

- First release: PostgreSQL, MySQL, MariaDB, SQL Server, Oracle and SQLite connections, a schema explorer, a SQL editor with history and bookmarks, and a table data viewer with editing.
