// Lines whose position decides how RapiDB splits a script. The SQL Server
// executor splits batches with this pattern, and the write review keeps the
// original text whenever any line matches one of them, so a layout can never
// join, split or re-count a batch.

/**
 * A SQL Server batch separator line: GO, an optional repeat count, block
 * comments and a line comment. The executor also checks that the GO is code,
 * not inside a comment or literal; the review needs only the line shape.
 */
export const MSSQL_GO_LINE_SOURCE = String.raw`^[\t ]*GO(?:[\t ]+(-?\d+))?(?:[\t ]*\/\*(?:(?!\*\/).)*\*\/)*(?:[\t ]*--[^\r\n]*)?[\t \r]*$`;

/** A MySQL DELIMITER directive at the start of a line, whatever follows. */
export const MYSQL_DELIMITER_LINE_SOURCE = String.raw`^[\t ]*delimiter\b`;

/** An Oracle "/" line ending a PL/SQL block. */
export const ORACLE_SLASH_LINE_SOURCE = String.raw`^[\t ]*\/[\t \r]*$`;
