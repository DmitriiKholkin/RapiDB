import * as elastic from "@elastic/elasticsearch";
import { clients } from "../clientModules";

// The CJS entry has different error constructors. Keep the driver's ESM entry.
clients.elastic = elastic;

export * from "@elastic/elasticsearch";
