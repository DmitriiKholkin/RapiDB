import { redactDiagnosticText } from "./diagnosticRedaction";
import { normalizeUnknownError } from "./errorHandling";

const PREFIX = "[RapiDB]";

export type LogLevel = "debug" | "info" | "warn" | "error";

export interface LogRecord {
  level: LogLevel;
  message: string;
  context?: string;
}

export type LogSink = (record: LogRecord) => void;

const consoleSink: LogSink = (record) => {
  const formatted = record.context
    ? `${PREFIX} ${record.context}: ${record.message}`
    : `${PREFIX} ${record.message}`;
  switch (record.level) {
    case "debug":
      console.debug(formatted);
      return;
    case "info":
      console.info(formatted);
      return;
    case "warn":
      console.warn(formatted);
      return;
    case "error":
      console.error(formatted);
      return;
  }
};

let activeSink: LogSink = consoleSink;

export function installLoggerSink(sink: LogSink): () => void {
  const previous = activeSink;
  activeSink = sink;
  return () => {
    activeSink = previous;
  };
}

const ERROR_CODE_FIELDS = [
  "code",
  "errno",
  "number",
  "sqlState",
  "state",
  "class",
] as const;

/** Name, message, driver codes and stack frames of an already redacted error. */
function describeError(error: Error): string {
  const head = error.message ? `${error.name}: ${error.message}` : error.name;
  const codes = ERROR_CODE_FIELDS.flatMap((field) => {
    const value: unknown = Reflect.get(error, field);
    return typeof value === "string" || typeof value === "number"
      ? [`${field}=${value}`]
      : [];
  });
  const frames =
    error.stack?.split("\n").filter((line) => /^\s+at /.test(line)) ?? [];
  return [
    codes.length > 0 ? `${head} (${codes.join(", ")})` : head,
    ...frames,
  ].join("\n");
}

function emit(
  level: LogLevel,
  context: string | undefined,
  message: string,
): void {
  activeSink({
    level,
    message: redactDiagnosticText(message),
    context: context === undefined ? undefined : redactDiagnosticText(context),
  });
}

export const logger = {
  debug(message: string): void {
    emit("debug", undefined, message);
  },

  info(message: string): void {
    emit("info", undefined, message);
  },

  warn(message: string): void {
    emit("warn", undefined, message);
  },

  error(context: string, error: unknown, secretContext?: unknown): Error {
    const normalized = normalizeUnknownError(error, secretContext);
    const safeContext = redactDiagnosticText(context, [secretContext, error]);
    if (activeSink === consoleSink) {
      console.error(`${PREFIX} ${safeContext}:`, normalized);
    } else {
      emit("error", safeContext, describeError(normalized));
    }
    return normalized;
  },
} as const;
