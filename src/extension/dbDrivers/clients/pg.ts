import * as pg from "pg";
import { clients } from "../clientModules";

clients.pg = pg;

export * from "pg";
