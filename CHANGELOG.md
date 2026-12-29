# Changelog

## Unreleased

### Performance

Times were measured on local test databases. Over a slow network, fewer requests matter more.

- When VS Code starts, RapiDB loads in about 40 ms instead of about 370 ms. Database clients load when you first use them.
- Table Viewer, ERD and connection form tabs open in about 40 ms instead of about 250 ms, and the query editor in about 180 ms instead of about 290 ms.
- Tabs in the background use less memory: 10 Table Viewers and 5 query tabs together took less than half as much as before.
- Table Viewer: while you page through an ordinary table, the next page takes 1 round trip to the server instead of 6 on PostgreSQL and 8 on MySQL, 2 instead of 8 on SQL Server, and 3 instead of 12 on Oracle. After a pause, a check of the connection can add one. Opening, sorting and filtering a table also take fewer round trips.
- Table Viewer: applying many edits to integer and decimal columns at once is faster on SQL databases, because RapiDB checks the saved rows in groups. An update of 1,000 rows took about half the time on PostgreSQL, MySQL and SQL Server, and about a third of the time on Oracle.
- Explorer: expanding a connection or a schema on a SQL database shows the names first and loads the columns after them. In a schema with 1,000 tables the names appeared in under 0.1 seconds instead of 0.2 to 0.9 seconds, depending on the database.
- ERD: a diagram of 300 tables loaded 4 to 8 times faster on PostgreSQL, MySQL, SQL Server and Oracle. Layout and search are faster in schemas with many unconnected tables.
- Query editor: a plain `SELECT * FROM table` on a big table can stop at the row limit instead of reading the whole table. See **Changed** for where this applies.
- Query results and the Table Viewer respond faster when you select cells or resize columns, most of all with hundreds of columns.
- SQL autocomplete is faster in schemas with thousands of tables.
- DynamoDB: a filtered table opens, pages and exports with far fewer requests. In a test with 3,000 items and 24 matches the first page took 7 requests instead of 352. A filter with few matches read the table almost one item at a time before, and could time out.
- PostgreSQL and SQL Server: idle connections stay open for up to 2 minutes instead of 30 seconds, on PostgreSQL only those to the connection's own database, so the first click after a short pause does not wait for a new one.

### Changed

- Table Viewer: on SQL databases and MongoDB, changing pages keeps the total from the last count. If another client adds or removes rows meanwhile, the total can be out of date until you use **Refresh**. RapiDB counts again after a new sort, filter or page size, and after your own changes.
- When a plain read, such as `SELECT * FROM table`, stops at the row limit, the total number of rows is not known. PostgreSQL results showed it before; use `SELECT COUNT(*)` when you need it. On Oracle and SQL Server the query editor still reads ordinary tables to their end, unless the connection is read-only. MCP `run_query` can stop early on every SQL database. See the [usage notes](https://github.com/DmitriiKholkin/RapiDB/blob/main/docs/usage-notes.md#results-and-exports).
- Oracle: RapiDB opens a new session after your own SQL, a table edit or a read of a view. Settings from `ALTER SESSION`, roles, package variables and rows in session temporary tables no longer carry over to the next run, so put statements that need them in one script. The database sees more logons than before.
- Oracle: temporary tables are read-only in the Table Viewer, with a message that explains why. Their rows exist only in the session that wrote them, so a row added there would be lost. Use one script in the query editor. **Refresh** notices when a table was recreated as temporary or permanent.
- Table Viewer: the text editor in a cell or confirmation dialog loads when you first need it. The dialog opens at once, and offers **Retry** if the editor cannot be loaded.

### Fixes

- Table Viewer: text typed in a column filter while rows are loading is no longer lost. The input keeps the focus, and the newest filter is applied as soon as the running read ends, even if that read fails. A load that starts or ends while you type elsewhere in VS Code no longer takes the focus.
- Table Viewer: a paste that arrives late no longer discards text you are typing in a cell and no longer overwrites a cell you edited meanwhile. A message says how many cells it skipped.
- Table Viewer: if a filter could not be loaded, for example after a timeout, a notice says that the rows shown do not match it.
- Table Viewer: when the check of a write with an unknown outcome fails, for example because of the filter, you can change the filter, page or sort and then use **Refresh**. The table stayed locked until you reopened it before.
- Table Viewer: when another program changes the columns, a tab that only has undo steps left loads the new structure. It stayed blocked before.
- Table Viewer: text typed quickly in the cell dialog is no longer reordered or lost, and **Apply** includes keys typed right before the click.
- Table Viewer: a double click on a button of a dialog or menu no longer also opens the cell under it, and can no longer confirm a dialog that has just opened.
- Cell dialog and query editor: **Apply** and **Run** wait for a paste or cut started just before them. If it fails, or you change the text or selection or start another paste or cut meanwhile, RapiDB says so and does not apply or run anything. **Run** also stops if the paste or cut changed the text you had selected, so it never runs the rest of the editor instead.
- Cell dialog and query editor: text typed right after a paste no longer cancels the paste, and two quick pastes are both inserted.
- A paste that arrives late, or a dialog that opens late, no longer takes the focus from another VS Code editor.
- Cell dialog: editing a text value with mixed line breaks, lone CRs or a byte order mark no longer changes the parts you did not edit, also when you delete, move or sort lines.
- Query editor and cell dialog: text dragged in from outside the editor is no longer inserted, because it arrived with a stray `$0` at its end. Use copy and paste. Dragging a selection inside the editor works as before.
- Query editor and cell dialog: Undo after **Format**, paste or cut no longer also removes the text typed just before it.
- Oracle: a script with a comment after its last statement, or with only a comment between two statements, now runs. It failed with ORA-00900 before, and uncommitted work was rolled back.
- Query editor: on SQLite, SQL Server, MongoDB, Redis, Elasticsearch and DynamoDB, a query that RapiDB can prove only read data no longer blocks **Run** with "outcome is unknown" after a disconnect, a lost connection or a timeout. On SQL Server this covers a single plain `SELECT`; scripts and some functions and table hints still count as unknown.
- Table Viewer: after a page fails to load, **Next** and **Previous** continue from the page shown instead of skipping one, and choosing the same page size or sort again retries it.
- Table Viewer: after a page failed to load, edits stay attached to their rows when you reconnect, and applying or deleting rows keeps you on the page of those rows.
- Table Viewer: the next page notices columns that another program renamed or dropped while the table is open, and the grid shows the current ones. On MySQL, SQLite and PostgreSQL it also notices added columns, and on MySQL a filter then uses the current column types.
- Table Viewer: a delete on a SQL database is refused, with nothing changed, if another program added a column after the rows were loaded. The row was deleted before, although it could hold data you had not seen.
- Table Viewer: **Refresh** also reconnects a disconnected tab while a write still needs to be verified or a conflict reviewed.
- Elasticsearch: unsaved edits stay attached to documents that have not changed after you disconnect and reconnect, also over SSH.
- SQLite: **Reconnect** and **Refresh** in the Table Viewer work after a stopped query, or after a disconnect during one. The banner says what was lost with the session.
- Export: an export that ends because the connection was disconnected or lost says so, and says that no file was written. After a disconnect it ended without a message before, and **Export Anyway** did nothing when the connection had ended meanwhile.
- Elasticsearch: a connection closed by the server or a proxy during a request is reported as such. The raw library text was shown before.
- PostgreSQL: a bit string of the wrong length is refused. `101` typed into a `bit(8)` column was saved as `10100000` before, and a longer one was cut, without a message.
- PostgreSQL: columns with a domain type are edited and checked like the type under the domain. A domain over `bytea` stored the wrong bytes before, one over an array could not be edited, and one over `numeric` rounded without a message.
- PostgreSQL and Oracle: a number that a negative scale would round, such as `126` in a `numeric(5,-2)` column, is refused. It was saved as `100` without a message before.
- Elasticsearch: numbers in the documents you save keep the spelling you typed. `10.0` was sent as `10` before, so a new index could map the field as whole numbers and calculate wrong sums.
- Elasticsearch: a request or `_source` with the same key twice in one object is refused instead of silently keeping the last one.
- Elasticsearch: when an ingest pipeline drops a document, RapiDB says that it was not saved. Add Row reported success before, and an edit reported a conflict.
- Elasticsearch: a page that is still loading is no longer cancelled when a request in the query editor changes an index.
- Elasticsearch: after a page size or sort failed to load, choosing it again loads the table instead of saying that the browsing snapshot ended.
- SQLite: RapiDB notices when an open database file was replaced, deleted or moved, and no longer reports edits to the old file as saved. You can still save the old data with `VACUUM INTO`. This does not cover Windows, attached databases in the query editor, or a copy written over the same file.
- SQLite: if the database file is replaced while RapiDB is opening it, RapiDB opens the current file or reports an error. Before, a later edit could damage the new file. The same holds for a file replaced during `ATTACH`: the Table Viewer does not edit it and asks you to attach it again.
- SQLite: an edit, a delete or a new row in the Table Viewer of an attached database is no longer reported as saved when the attached file was replaced or deleted meanwhile.
- Table Viewer: if your changes were saved but the table could not be reloaded, a message says so, so that you do not enter them twice.
- Table Viewer: when the connection is lost before a change is sent, or cannot be opened, RapiDB says that nothing was changed and why, instead of "outcome may be unknown".
- MongoDB and Redis: deleting rows in the Table Viewer ends at the operation time limit when the server does not answer, and says that the data may have changed. Before, "Deleting…" stayed until you disconnected.
- MongoDB: when the connection is lost during a write and the automatic retry is refused or cannot log in, RapiDB says that the outcome is unknown. `insertMany` states an exact number of inserted documents only when the server confirmed it.
- MongoDB: a delete that the server refused is reported as not executed instead of unknown.
- Table Viewer: a table or collection with a column whose name is empty opens instead of crashing. The column is shown as `(empty name)`.
- Query editor: Cmd/Ctrl+Enter and F5 in the Find and Replace boxes no longer run the SQL.
- Query editor: formatting a very large SQL text, or opening one from the history, no longer crashes RapiDB's tabs. The text stays as it is, and **Format** says why. A `VALUES` or `IN` list of more than about 3,600 elements, or a statement with some thousand joins, conditions or columns, is no longer formatted.
- SQL Server: with `SET NOCOUNT ON`, the query editor says that the affected row count is unavailable instead of showing 0.
- DynamoDB over SSH: a request that takes longer than 10 seconds no longer breaks the connection or loses its result.
- DynamoDB: applying an edit to a table that no longer exists says that nothing was written, and MCP reports the table as not found.
- Read-only mode and MCP refuse more PostgreSQL and MySQL functions that change the server, and MCP refuses more PostgreSQL functions that read server files.
- Table Viewer and export: a read that fails on a silent network, or reaches the time limit on SQLite, no longer says that data may have changed.
- PostgreSQL: **Stop** could leave the statement running on the server when the request to cancel it got lost or arrived too early. RapiDB now repeats the request until the server confirms, for up to about 10 seconds.
- PostgreSQL: on a TLS connection, the request to cancel a statement is sent encrypted. It was sent unencrypted before. This also holds when encryption comes from the `PGSSLMODE` environment variable.
- Oracle: a table edit that was waiting for a locked row could still be saved after you disconnected. It is now rolled back. RapiDB shows its outcome as unknown, so check the data after you reconnect.
- Oracle, PostgreSQL and Elasticsearch: disconnecting ends operations that are still running within about a second. Some, such as an Oracle query or loading PostgreSQL metadata, kept waiting until the operation time limit.
- Oracle: settings changed by your SQL, or by a procedure, function or trigger it ran, no longer affect later queries and tables. Before, a changed date format could show up in the next result.
- PostgreSQL, MySQL, MariaDB and SQL Server: settings, variables and locks that a trigger leaves behind during a table edit no longer reach later queries.
- Oracle: when the database refused connections after a session was lost, RapiDB could try to reconnect over and over without a pause. It no longer does.
- PostgreSQL: when the server closes an idle session, RapiDB no longer treats the whole connection as lost.
- MySQL: if the network silently drops a connection that has been idle for more than 5 seconds (for example after a VPN change), the next action no longer hangs until the operation timeout. RapiDB checks such a connection before using it, and closes it after 2 minutes without use.
- Oracle: a `RENAME` that a script repeats word for word now runs every time. The repeated one did nothing before, but was reported as successful.
- Oracle: **Show DDL** no longer changes the output of your own `DBMS_METADATA.GET_DDL` calls.
- Table Viewer: when a delete was committed but the check after it failed, the message says how many rows the database reported as deleted, or that the number is unknown.
- Table Viewer: the warning about a write with an unknown outcome could stay for good after **Revert All**. You can now close it after a successful **Refresh**; until then its close button is inactive and says why.
- ERD: a relation is no longer shown as one-to-one when its only matching unique index is invalid (PostgreSQL) or disabled (SQL Server), because such an index does not rule out duplicates.
- Explorer: the expanded columns, constraints, indexes and triggers of a table stay open after a refresh or a schema change.
- Selecting cells by dragging stops when you switch to another window. The grid could keep scrolling before.
- MySQL: a table with 4,096 columns and a primary key now shows its rows in the Table Viewer. It opened as an empty grid before.
- MySQL and MariaDB: an executable comment (`/*!...*/`, `/*M!...*/`) placed after a lone carriage return inside a `--` or `#` comment is now refused like any other. The server ends such a comment only at a line feed, so it would have run the comment's contents.
- SQLite: an **Equals** or **Not equals** filter with a number on a `REAL`, `FLOAT` or `DOUBLE` column no longer matches stored text and blobs, such as `'abc'` for `0`. This applies to the Table Viewer and to MCP `read_table`.
- MongoDB: negative zero (`-0.0`) in a document or filter is kept as Double `-0`, as in mongosh. It was stored as Int32 `0` before.
- MCP writes say truthfully what happened in more cases:
  - SQL Server: a write whose trigger throws is reported as failed with nothing changed, not as work that stays.
  - SQL Server: error 3609 from a trigger is reported as an unknown outcome with the server's error, not as a lost connection.
  - Oracle: a write whose trigger or PL/SQL code raised an error is reported as unknown, because that code may have committed work.
  - Oracle: a failed DDL statement with `ORA-00902` after pending changes is reported as unknown, not as rolled back.
  - Redis: a script stopped by the time limit after it changed data is reported as partial, with the interrupted command unknown.
- MCP on SQLite: cancelling a read of a database file stops it at once. It could keep running for up to 30 seconds before and make the next MCP call fail.
- MCP on SQLite: `execute_write` refuses statements that would return the database file's path, such as `PRAGMA database_list`, as `run_query` already did. Quoted spellings such as `"database_list"` or `main.[database_list]`, and the table name written as a string (`FROM 'pragma_database_list'`), are refused too.
- Oracle: **Format** and **Show DDL** keep each SQL\*Plus `/` line on its own line. A formatted package or trigger was joined to the next statement and saved in an invalid state when run. A `/` line inside a comment or literal no longer splits the script, and `q'[...]'` literals that span lines are kept exactly as written.
- Oracle: Add Row and cell edits keep a negative offset such as `-08:00` in a `TIMESTAMP WITH TIME ZONE` value without fractional seconds. It was stored as `+08:00` before.
- Oracle: a `CREATE` that Oracle saves with a compile error is shown in the query editor as a finished run with its error, without the "Previous query outcome is unknown" banner. In a script, the summary says that the `CREATE` ran, so Oracle committed any earlier changes. MCP still reports it as unknown.
- Oracle: `BINARY_DOUBLE` and `BINARY_FLOAT` cells accept `NaN`, `Infinity` and `-Infinity`, and `BINARY_DOUBLE` accepts any value that is exactly a double, such as `0.30000000000000004`.
- PostgreSQL: valid `inet`, `cidr`, `macaddr`, `tsvector` and `tsquery` edits that the server rewrites into its own spelling, such as `10.0.0.1/32`, are saved. They were rolled back as failed verification before.
- PostgreSQL: edits of `money` and `interval` values and of columns with a domain type are checked after saving, like other types. A value that a trigger or the type itself changed, such as `12.345` rounded in a `money` column, is rolled back and reported.
- PostgreSQL: a new row in a table without a primary key is checked before it is saved, and more column types can be added there.
- PostgreSQL: valid values in arrays such as `inet[]` are no longer refused because the server spells them differently.
- PostgreSQL: an interval typed as JSON, such as `{"milliseconds":250}`, keeps milliseconds and microseconds. Unknown parts are refused.
- PostgreSQL, SQL Server and Oracle: editing a primary key no longer reports success when a trigger kept the old key.
- Oracle: editing a `CHAR` primary key no longer fails with a verification error.
- PostgreSQL: a `tsvector` value with word positions that the server would cut is refused.
- SQL Server: **Show DDL** keeps the names of user-named `DEFAULT` constraints.
- SQL Server: **Show DDL** writes the schema of user-defined types, and keeps `SPARSE`, column sets, `ROWGUIDCOL`, the nullability of such columns and of persisted computed columns, and `DESC` in primary keys. The script of a table type with text columns now runs.
- PostgreSQL and Oracle: refreshing a table that was dropped elsewhere says that it does not exist.
- MySQL: a script refused because it changes `sql_mode` and contains backslashes is no longer reported with an unknown outcome, and the message says how to rewrite it.
- MongoDB: when the connection is lost right before **Apply** writes, the message gives the connection error and says that nothing was written.
- SQL Server: a `bit` filter accepts `0`, `1`, `true` or `false` and refuses other values.
- SQLite: numbers typed into a column without a declared type, or `ANY` in a `STRICT` table, are stored as numbers, not as text.
- SQLite: `REAL` cells accept any value that is exactly a double, and `Infinity` and `-Infinity`. The SQL preview shows infinity as `9e999`.
- SQLite: the ERD shows a column without a declared type as `(no type)` instead of `text`.
- MongoDB: a collection with a document too large to sample no longer stops RapiDB from loading the fields of the other collections.
- MongoDB: a hex value that is not 16 bytes is refused in a UUID field.
- MongoDB: an aggregate ending in `$out` or `$merge` shows "Affected row count unavailable" instead of "0 rows affected".
- MongoDB: an update the server rejects, such as a duplicate key, is reported as not executed instead of having an unknown outcome.
- MongoDB `_id`, Elasticsearch `_id` and DynamoDB key attributes are read-only in existing rows. Add Row still sets them.
- DynamoDB: **Not equal** on a binary attribute keeps items that lack the attribute, as DynamoDB's own `<>` does for other types.
- DynamoDB: the set dialogs name the value that is not valid and say that a set cannot be empty.
- Redis: keyspace tab titles and the Apply confirmation name the database, such as `db5.orders:*`.
- Redis: a single `EVAL` or `FCALL` that wrote and then failed says it may have written.
- Redis: deleting a stream in the Table Viewer explains why it is refused instead of suggesting Refresh and retry.
- Table Viewer: an export stops with a message naming a column the grid does not know, instead of leaving it out of the file without a word. This happens with a MongoDB or DynamoDB field found only in rows the grid has not loaded, or a column added after the table was opened. A column you hid is still left out as before. On SQL databases it also stops when a column of the grid was renamed or dropped.
- Table Viewer: after a sort, page or page size that is refused (Elasticsearch's 10,000-row limit, Redis key limits), the next read uses the last settings that worked, and a refused filter clears the old rows. After other errors, such as a timeout, Retry asks for the requested page again.
- Table Viewer: a delete the server refuses, for example because of a foreign key, says that no changes were made, as a refused update already did. A refused NoSQL update says once that no changes were written.
- Table Viewer: a reversed **Between** says which value goes in which box.
- Query editor: a result cut at the 10,000-row ceiling no longer suggests raising **RapiDB: Query Row Limit**, which cannot lift it.
- ERD: when **Hide non-focus** or **Hide isolated** changes which tables are shown, the view fits the remaining tables. Typing that leaves the same tables shown does not move the view.
- MySQL: rollback refusals say "an INSERT trigger" and "an UPDATE trigger".
- MCP: when a call runs into the time limit in `rapidb.dbOperationTimeoutSeconds`, the error names the limit and the setting instead of giving a general error.
- MCP log: a lost connection is logged once, without a mutation outcome for reads.
- The usage notes explain the `json-null` and `json-value` markers in JSON exports.
- Oracle: a Table Viewer write the server rejects (for example a violated constraint) is reported as not executed only when no enabled trigger for that kind of write could have run. A trigger that completed before the error may have committed work in an autonomous transaction, so the outcome is now unknown in that case. When every statement sent matched no row, only a statement-level trigger makes it unknown, since row triggers did not fire. A write that fails verification after a trigger ran is unknown in the same way.
- Oracle: an update of a row that another session changed or deleted says it was not executed, as on the other SQL engines, instead of "its outcome may be unknown".
- MCP on Oracle: a `CREATE` saved with compile errors (ORA-24344) stays unknown in `execute_write`, but the reason now says that the DDL ran and committed, and `databaseError` holds the compile errors.
- DynamoDB: an Add Row that DynamoDB rejects as invalid (a missing sort key, a key that is too long) says no item was written instead of "Insert outcome is unknown". A missing key attribute is refused before the request is sent.
- DynamoDB: an **Equals**, **Not equal** or **In list** filter on a binary attribute refuses a value that is neither `0x` hex nor base64, instead of silently matching the wrong items. This applies to MCP `read_table` too.
- DynamoDB: a string set with duplicate values is refused, as number and binary sets already were. DynamoDB stored it with the duplicates merged before.
- MongoDB: Table Viewer CSV export writes the values as the grid shows them, such as `11999` and `2024-03-01 10:20:30`, instead of Extended JSON such as `{"$numberInt":"11999"}`. JSON export still writes canonical Extended JSON.
- MongoDB: Extended JSON wrappers such as `{"$numberLong": …}` or `{"$date": …}` typed into a document cell or Add Row are refused with a pointer to the Query Editor. They were stored as literal sub-documents before, which broke the collection's JSON export.
- PostgreSQL: a **Contains** filter on an array column matches the text the grid shows, such as `1,2,null`. This applies to MCP `read_table` `like` too.
- Redis: a prefix with more than 5,000 keys opens with the filter row and the refusal, so an **Equals** or **In list** filter on the key loads those keys. The refusal names these filters instead of MCP's `eq` and `in`. A first page refused on other engines also keeps the filter row.
- Table Viewer: after a metadata refresh failed (for example a locked SQLite file), Apply, Add Row, Delete and export retry it once instead of repeating the old error until an Explorer refresh.
- Table Viewer: an edit that matches no row says a trigger may have skipped it, as well as another user changing the row.
- Table Viewer: a write conflict says "no changes were written" once. A read-only cell dialog offers only **Close**. A successful delete clears an old Apply error, and **Revert All** appears only when there are unsaved changes.
- Table Viewer: **Equals** and **Not equal** on floating-point columns compare exactly on PostgreSQL, MySQL, SQL Server, SQLite and Oracle, instead of also matching nearby numbers. `1735430000` matched more than a thousand neighbouring values before. All filter operators now agree with each other, and a number typed as the grid shows it finds its row. This applies to MCP `read_table` too.
- Table Viewer: new rows are inserted in the order you added them, so a parent row can come before its child.
- Table Viewer: a key value freed by one edit can be given to another row in the same **Apply**, also when it is spelled differently.
- Table Viewer: an export of all rows no longer leaves out a MongoDB or DynamoDB field that the grid showed earlier and does not show now. It stops with a message instead.
- Table Viewer: a page that is too large to show reports an error instead of loading for ever.
- Table Viewer: when rows were deleted but the table could not be reloaded, RapiDB says that they were deleted, and the warning goes away after the next successful read. The message for a delete that removed nothing names a trigger as a possible reason.
- Messages about a stored binary value show it as hex.
- MySQL: rows with a `ZEROFILL`, `BIT` or `YEAR` key, and rows of tables with `FLOAT UNSIGNED` or `DOUBLE UNSIGNED` columns, can be deleted.
- MySQL: a zero or partial date (`0000-00-00`, `2024-02-00`) can be corrected under the default strict mode, and a time without seconds (`2025-01-02 10:00`) is accepted in a cell.
- MySQL: `SET` values are accepted in any order, and `ENUM` and `SET` values in any letter case where the collation ignores case. When the key of a new row comes from a `DEFAULT`, the refusal says to type the key.
- PostgreSQL: a missing file in `COPY` or `pg_read_file` no longer blocks **Run** as an unknown outcome. `COPY ... TO STDOUT` is refused with a reason instead of reporting success without rows.
- SQL Server: **Show DDL** keeps the XML schema collection of an `xml` column. A connection error names a database that cannot be opened. A `real` primary key can be changed to a number such as `0.7`.
- Oracle: query results with repeated column names, `FOR UPDATE`, sequences, returned cursors or object columns keep microseconds, time zone offsets and early years. Where RapiDB cannot tell an empty LOB from NULL, or cannot read `ANYDATA` or `CURSOR` columns, the result says so.
- Oracle: a cursor returned with `DBMS_SQL.RETURN_RESULT` shows its rows when it has a `CLOB`, `BLOB`, `JSON` or `VECTOR` column.
- Oracle: BC dates are shown with a minus sign (`-0044-03-15`) and can be typed that way in cells and filters. They looked like AD dates before.
- Oracle: one time zone value past year 9999 in UTC no longer makes filters on its column fail, and **In list** and **Between** on a `FLOAT` column accept numbers beyond its range.
- Oracle: empty `CLOB` and `BLOB` cells can be edited in a table with a nested table column, and `VECTOR` values are shown as arrays.
- SQLite: `0x...` typed into a `BINARY`, `VARBINARY`, `BYTEA` or `IMAGE` column is stored as bytes. It was stored as text before.
- SQLite: a cell whose stored type differs from its column type can be edited, and text in a `BLOB` column is shown as it is. A `true` filter on a `BOOLEAN` column also finds the text `true`.
- SQLite: a damaged file shows SQLite's own error, and the connection stays usable.
- MongoDB: documents with number-like keys that are not stored in ascending order, such as `"2024"` before `"2023"`, can be edited and deleted. The stored key order is kept.
- MongoDB: rows of a time series collection can be deleted in the Table Viewer.
- MongoDB: **Show DDL** includes the simple collation of an index when the collection has another default.
- MongoDB: a failed `updateMany`, `deleteMany`, `insertMany`, `$merge` or `$out` shows the server's message, not only its code.
- MongoDB: a collection with large documents opens even if its schema sample exceeds 4 MiB, **Equals** on a binary field accepts `{"$binary": ...}`, and `db.a.b.find()` is refused with the form to use, `db.getCollection("a.b")`.
- Elasticsearch: editing, adding or deleting rows no longer waits for an index refresh for every row. The index is refreshed once at the end: deleting 100 rows took over 100 seconds before and takes about a second now. A failed refresh no longer makes a saved change look unknown.
- Elasticsearch: **Add Row** is refused when the index was deleted or replaced after the table was loaded, instead of creating it again with a guessed mapping.
- Elasticsearch: a complete export is kept when its snapshot cannot be closed, a failed edit names the real cause, and **Refresh** keeps your unsaved edit after the index was rebuilt or the document was deleted.
- DynamoDB: an edit refused for missing rights or expired credentials is reported as not written, and **Contains** with a plain number also finds that number in lists.
- Redis: sorted set scores that are blank, not decimal or would be rounded are refused, and large scores shown in the grid can be saved back.
- MCP: `read_table` returns the value of a SQL Server `sql_variant` instead of an internal object, an invalid `rapidb.mcp.port` is reported, and an unsupported MongoDB cursor modifier such as `.count()` is refused with the reason.
- MCP and read-only connections: a refused query that starts with a parenthesis, `TABLE` or `VALUES` explains how to write it as a read.
- Oracle: the query editor shows numbers inside `JSON` columns exactly. A number of more than about 16 digits was rounded before.
- Oracle: opening the storage table of a nested table column says that Oracle does not allow it and names the table to open, instead of showing an empty page.
- MySQL: **Show DDL** of a table with partitions, invisible columns or indexes and similar clauses gives a statement that **Run** accepts. These clauses were inside executable comments before.
- MongoDB: **Between** on a date field with the bounds in the wrong order is refused with the right order, and `{"$binary": ...}` with an invalid subtype is refused instead of being read as subtype 0.
- Table Viewer: when a filter or a page that is too large replaces the rows with an error, the table says that the rows were not loaded, not "0 rows total".
- Table Viewer: after a disconnect, a confirmed delete is no longer described as still in progress.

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
