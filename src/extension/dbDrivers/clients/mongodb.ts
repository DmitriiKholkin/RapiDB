import * as mongo from "mongodb";
import { clients } from "../clientModules";

clients.mongo = mongo;

export * from "mongodb";
