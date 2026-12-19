// The host also needs drivers synchronously for metadata, preflight and error
// classification. Literal requires let esbuild cache one module per bundle,
// shared with ordinary imports inside each driver.
export const lazy = {
  get dynamodb(): typeof import("./dbDrivers/dynamodb") {
    return require("./dbDrivers/dynamodb");
  },
  get dynamodbConnection(): typeof import("./dbDrivers/dynamodbConnection") {
    return require("./dbDrivers/dynamodbConnection");
  },
  get dynamodbTarget(): typeof import("./dbDrivers/dynamodbTarget") {
    return require("./dbDrivers/dynamodbTarget");
  },
  get elasticsearch(): typeof import("./dbDrivers/elasticsearch") {
    return require("./dbDrivers/elasticsearch");
  },
  get mongodb(): typeof import("./dbDrivers/mongodb") {
    return require("./dbDrivers/mongodb");
  },
  get mongodbTypedJson(): typeof import("./dbDrivers/mongodbTypedJson") {
    return require("./dbDrivers/mongodbTypedJson");
  },
  get mssql(): typeof import("./dbDrivers/mssql") {
    return require("./dbDrivers/mssql");
  },
  get mysql(): typeof import("./dbDrivers/mysql") {
    return require("./dbDrivers/mysql");
  },
  get oracle(): typeof import("./dbDrivers/oracle") {
    return require("./dbDrivers/oracle");
  },
  get postgres(): typeof import("./dbDrivers/postgres") {
    return require("./dbDrivers/postgres");
  },
  get redis(): typeof import("./dbDrivers/redis") {
    return require("./dbDrivers/redis");
  },
  get sqlite(): typeof import("./dbDrivers/sqlite") {
    return require("./dbDrivers/sqlite");
  },
};
