import * as aws from "@aws-sdk/client-dynamodb";
import { clients } from "../clientModules";

clients.aws = aws;

export * from "@aws-sdk/client-dynamodb";
