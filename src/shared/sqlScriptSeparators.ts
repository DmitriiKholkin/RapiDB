export const MSSQL_GO_LINE_SOURCE = String.raw`^[\t ]*GO(?:[\t ]+(-?\d+))?(?:[\t ]*\/\*(?:(?!\*\/).)*\*\/)*(?:[\t ]*--[^\r\n]*)?[\t \r]*$`;

export const MYSQL_DELIMITER_LINE_SOURCE = String.raw`^[\t ]*delimiter\b`;

export const ORACLE_SLASH_LINE_SOURCE = String.raw`^[\t ]*\/[\t \r]*$`;
