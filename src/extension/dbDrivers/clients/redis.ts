import * as redis from "redis";
import { clients } from "../clientModules";

clients.redisClient = redis;

export * from "redis";
