<div align="center">

<br/>

# RapiDB - Database Client for VS Code

### PostgreSQL · SQL Server · MySQL · MariaDB · SQLite · Oracle
### Redis · MongoDB · Elasticsearch · DynamoDB
#### All in one place. Never leaving your editor.
#### 🤖 Let AI agents read your databases, too: built-in MCP server, off until you turn it on.

<br/>

[![Open VSX](https://img.shields.io/open-vsx/dt/DmitriiKholkin/rapidb?style=flat-square&label=Open%20VSX&logo=visualstudiocode&color=007ACC&labelColor=555555)](https://open-vsx.org/extension/DmitriiKholkin/rapidb)
[![GitHub](https://img.shields.io/github/v/tag/DmitriiKholkin/RapiDB?style=flat-square&label=GitHub&color=007ACC&labelColor=555555)](https://github.com/DmitriiKholkin/RapiDB)
[![License](https://img.shields.io/badge/License-MIT-007ACC?style=flat-square&labelColor=555555)](https://opensource.org/licenses/MIT)

<br/>

<a href="https://marketplace.visualstudio.com/items?itemName=DmitriiKholkin.rapidb">
  <img src="https://img.shields.io/badge/Install%20from%20VS%20Marketplace-007ACC?style=for-the-badge&logo=visualstudiocode&logoColor=white" alt="Install from VS Marketplace"/>
</a>

<br/>

---

*You're deep in the code. Something's off in the data.*
*Now you have to alt-tab to DBeaver, wait for it to wake up,*
*click through five menus...*

**RapiDB kills that context switch.**
Your database lives in the sidebar - same window, same shortcuts, same theme.

<img src="https://raw.githubusercontent.com/DmitriiKholkin/RapiDB/main/media/screenshots/workspace.png" alt="RapiDB in VS Code: grouped connections, PostgreSQL schema explorer, and order data" width="100%" />

---

<br/>

# ⚡ What it actually does

</div>

<br/>

## 🤖 Let AI agents read your databases (MCP)

Ask GitHub Copilot or another MCP client about your data. RapiDB's local **MCP server** lets AI agents browse schemas, read table data, and run supported read-only queries on the connections you choose.

**You stay in control:**

- 🔒 **Off by default.** Nothing runs until you turn on `rapidb.mcp.enabled`. The server listens on `127.0.0.1` only, needs a secret token, and never starts in an untrusted workspace.
- 👁️ **Opt in per connection.** Agents see only the connections whose **MCP access** you set. All other connections stay invisible to them.
- 📖 **Read-only first.** With **Read-only**, agents can read, and RapiDB refuses the writes it can detect. Also use a database user with only the rights agents need.
- ✅ **Writes need your review.** With **Read and write**, agents can request writes, but RapiDB runs them only after you open **Review Request**, read the full statement in its review tab, and choose **Run Once**. Connections opened read-only never accept writes.

**Set it up:**

1. Turn on `rapidb.mcp.enabled`.
2. In **Edit Connection**, set **MCP access** to **Read-only** or **Read and write**. Only connections from your user settings can opt in.
3. **Optional for external clients:** If your client saves the server URL for later use, set `rapidb.mcp.port` to a free fixed port (for example, `5050`) before copying the config. The default `0` picks a free port each time the MCP server starts, including after restarting VS Code.
4. In VS Code, select **RapiDB** from the MCP server list. For other clients, run **RapiDB: Copy MCP Config** and keep the copied token private.

See the [MCP usage notes](https://github.com/DmitriiKholkin/RapiDB/blob/main/docs/usage-notes.md#mcp-server-for-ai-agents) for database support, limits, and security guidance.

<br/>

## 🔌 Connect to anything

PostgreSQL, SQL Server, MySQL, MariaDB, SQLite, Oracle, Redis, MongoDB, Elasticsearch, DynamoDB - all supported out of the box. Pick an engine, give the connection a name and color, and group it into a folder for Production, Staging, or local development.

<table>
  <tr>
    <td width="50%" valign="top">
      <img src="https://raw.githubusercontent.com/DmitriiKholkin/RapiDB/main/media/screenshots/connection-setup.png" alt="Connection setup with a name, folder, color, and nine database engine choices" width="100%" />
    </td>
    <td width="50%" valign="top">
      <img src="https://raw.githubusercontent.com/DmitriiKholkin/RapiDB/main/media/screenshots/connection-access.png" alt="PostgreSQL connection details and the optional read-only mode" width="100%" />
    </td>
  </tr>
</table>

> **Read-only mode** blocks table edits and restricts query execution. On SQL Server and Oracle, the Query Editor allows one supported `SELECT` per run. Use database-enforced read-only permissions for reliable protection.

<br/>

## 🔐 Credentials, TLS & SSH

Store credentials with **VS Code Secret Storage**, configure encryption, or connect through an **SSH bastion** - all from the same form.

Saved credentials are bound to the target they were saved for: when the host, database or user changes, re-enter them in **Edit Connection**. See the [usage notes](https://github.com/DmitriiKholkin/RapiDB/blob/main/docs/usage-notes.md#editing-shared-connection-settings) for details.

<p align="center">
  <img src="https://raw.githubusercontent.com/DmitriiKholkin/RapiDB/main/media/screenshots/connection-security.png" alt="Secret Storage, password management, encryption, and SSH tunnel settings" width="620" />
</p>

> **SSH safety:** run the extension host in a trusted environment, require database authentication, and disconnect unused tunnels. Local processes may access an open SSH forward.

<br/>

## 🌲 Browse your schema without a single query

Explore databases, schemas, tables, views, materialized views, functions, procedures, sequences, and types. Expand a table to inspect columns, primary and foreign keys, constraints, indexes, and triggers. Click a table to open its data, or view its DDL from the context menu.

Redis keys are grouped by prefix, with separate **All keys** and **Unprefixed keys** views.

<p align="center">
  <img src="https://raw.githubusercontent.com/DmitriiKholkin/RapiDB/main/media/screenshots/structure.png" alt="Invoice table structure with column types, primary and foreign key indicators, constraints, indexes, and triggers" width="440" />
</p>

<br/>

## 🧩 ERD with foreign key links

Open ERD from a database or schema node to see how your tables connect - including relationships across schemas. Search by table, schema, or column, zoom into a relationship, and open table data straight from the diagram. RapiDB follows your editor's light or dark theme.

<img src="https://raw.githubusercontent.com/DmitriiKholkin/RapiDB/main/media/screenshots/erd.png" alt="Light-theme ERD showing 16 tables and foreign key relationships across public, billing, inventory, and audit schemas" width="100%" />

<br/>

## ✏️ Write SQL and see the results

The query editor runs on **Monaco** - the same engine as VS Code itself. You get:

- 🎨 Syntax highlighting & SQL formatting (button / `Shift+Alt+F`)
- 🧠 Schema-aware SQL autocompletion - knows your actual tables and columns
- ⌨️ `Ctrl+Enter` / `Cmd+Enter` or `F5` to run · Select a fragment to run just that part
- ↕️ Drag the divider to resize editor vs results
- 📊 View query results and execution time directly below your SQL
- 📤 Export the displayed results to CSV or JSON

When a script fails, the editor shows which statement failed and keeps the results of the statements before it. See [Query execution](https://github.com/DmitriiKholkin/RapiDB/blob/main/docs/usage-notes.md#query-execution) for details.

<img src="https://raw.githubusercontent.com/DmitriiKholkin/RapiDB/main/media/screenshots/sql-editor.png" alt="SQL editor running a warehouse inventory query with joins and displaying low-stock results" width="100%" />

<br/>

## 🗂️ Query History & Bookmarks

Keep useful queries close at hand. **Query History** lets you reopen previous queries with their connection; the editor's **Bookmark** button saves queries you want to reuse.

<p align="center">
  <img src="https://raw.githubusercontent.com/DmitriiKholkin/RapiDB/main/media/screenshots/query-history-and-bookmarks.png" alt="Query History and Bookmarks in the RapiDB sidebar, with saved queries linked to Core Platform" width="400" />
</p>

> Query text may contain sensitive data and is saved without redaction. Set `rapidb.queryHistoryLimit` to `0` to disable history. Bookmarks and editor drafts are stored separately; clearing history does not remove them.

<br/>

## ✍️ Browse and edit table data

Open a table to work with your data in a **virtualized grid**. Sort and resize columns, filter individual fields, and distinguish keys, numbers, dates, and NULL values at a glance.

See the [Table Viewer notes](https://github.com/DmitriiKholkin/RapiDB/blob/main/docs/usage-notes.md#table-viewer-filters) for engine-specific editing and filtering behavior.

| Feature | Detail |
|---|---|
| Pagination | 25 / 100 / 500 / 1000 rows per page |
| Filtering | Draft-aware per-column filters |
| Inline editing | Double-click a cell (or press F2) → type → Enter |
| New rows | **Add Row** in the toolbar; new rows appear at the top |
| Deletion | Select rows and delete |
| Export | CSV or JSON from the toolbar |
| Safety | Preview changes before applying; transactional where supported |

<img src="https://raw.githubusercontent.com/DmitriiKholkin/RapiDB/main/media/screenshots/table-data.png" alt="Invoice table with primary and foreign key indicators, per-column filters, typed values, CSV and JSON exports, and pagination" width="100%" />

Editing support depends on the database engine and column types. Review important changes and keep backups.

<br/>

---

## ⚙️ Settings worth knowing

| Setting | Default | What it does |
|---|---|---|
| `rapidb.connectionTimeoutSeconds` | `15` | Connection timeout in seconds |
| `rapidb.dbOperationTimeoutSeconds` | `180` | Timeout in seconds for each query, table read, table edit or other database operation |
| `rapidb.queryRowLimit` | `10000` | Displayed rows per query, up to 10,000 |
| `rapidb.queryHistoryLimit` | `100` | Saved history entries; `0` disables history |
| `rapidb.defaultPageSize` | `25` | Default rows per page in the Table Data Viewer |
| `rapidb.export.csvUtf8Bom` | `false` | Add a UTF-8 BOM to CSV exports for Excel |
| `rapidb.skipTableMutationPreview` | `false` | Skip table mutation command previews; deleting multiple Redis keys still requires confirmation |
| `rapidb.mcp.enabled` | `false` | Start the local MCP server in trusted workspaces; only opted-in connections are exposed |
| `rapidb.mcp.port` | `0` | Port on `127.0.0.1`; `0` picks a free port at startup, a fixed port is never replaced by another |

For database-specific behavior and safety details, see the [usage notes](https://github.com/DmitriiKholkin/RapiDB/blob/main/docs/usage-notes.md).

---

## 🚀 Get started in 4 steps

1. Install the extension.
2. Click the RapiDB icon in the Activity Bar.
3. Hit **Add Connection (+)** and fill in your credentials.
4. Explore, query, and edit.

---

## 💬 Found a bug? Have an idea?

**[⭐ Leave a review in the Marketplace](https://marketplace.visualstudio.com/items?itemName=DmitriiKholkin.rapidb&ssr=false#review-details)** or **[Open VSX](https://open-vsx.org/extension/DmitriiKholkin/rapidb/reviews)** - even a short one helps others decide whether RapiDB fits their workflow and supports the project.

**[🐛 Open an issue on GitHub](https://github.com/DmitriiKholkin/RapiDB/issues)** - include steps to reproduce and the database type.

---

<div align="center">

**MIT License** · Made with love and the desire to never alt-tab again

</div>
