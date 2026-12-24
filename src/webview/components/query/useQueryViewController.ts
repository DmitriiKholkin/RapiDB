import { useCallback, useEffect, useRef, useState } from "react";
import type { QueryDatabaseFields } from "../../../shared/queryDatabaseTarget";
import {
  isRecord,
  parseBookmarkSavedPayload,
  parseQueryRunIdentity,
  parseQueryRunOutcome,
  parseQueryTargetBinding,
  parseQueryTargetChangeResult,
  type QueryBookmarkPayload,
  type QueryEditorLanguage,
  type QueryEditorPresentation,
  type QueryRunIdentity,
  type QuerySchemaPayload,
  type QueryTargetBinding,
  sameQueryRun,
} from "../../../shared/webviewContracts";
import {
  type ConnectionEntry,
  hasQueryResultDetails,
  type QueryResult,
  readQueryErrorOutcome,
  type SchemaObject,
  useConnectionStore,
  useQueryStore,
  useSchemaStore,
} from "../../store";
import { onMessage, postMessage } from "../../utils/messaging";
import { isArrayOf, isString } from "../../utils/replyShape";
import { readWebviewState, updateWebviewState } from "../../utils/vscodeState";
import type { MonacoEditorHandle } from "../MonacoEditor";
import {
  DEFAULT_EDITOR_H,
  DEFAULT_EDITOR_RATIO,
  DIVIDER_H,
  MIN_EDITOR_H,
  QUERY_EDITOR_RESERVED_HEIGHT,
  queryConnectionName,
  resolveQueryEditorState,
  TOOLBAR_H,
} from "./queryViewHelpers";
import { useQueryRunRecovery } from "./useQueryRunRecovery";

const BLANK_QUERY_VALIDATION_MESSAGE =
  "Select or enter a query before running.";
const MULTIPLE_SELECTIONS_MESSAGE =
  "Multiple selections cannot be run together. Select a single query to run.";
const INVALID_QUERY_RESULT =
  "The host returned an invalid query result. The query may have executed; verify before retrying.";

function hasResultRows(result: Record<string, unknown>): boolean {
  return (
    isArrayOf(result.columns, isString) &&
    isArrayOf(result.rows, isRecord) &&
    (result.columnMeta === undefined ||
      isArrayOf(result.columnMeta, isRecord)) &&
    Number.isFinite(result.rowCount)
  );
}

function isQueryResult(
  payload: Record<string, unknown>,
): payload is Record<string, unknown> & QueryResult {
  return (
    hasResultRows(payload) &&
    Number.isFinite(payload.executionTimeMs) &&
    (payload.rowCountKind === undefined ||
      payload.rowCountKind === "returned") &&
    (payload.truncatedAtDefaultLimit === undefined ||
      payload.truncatedAtDefaultLimit === true) &&
    (payload.affectedRows === undefined ||
      (typeof payload.affectedRows === "number" &&
        Number.isInteger(payload.affectedRows) &&
        payload.affectedRows >= 0)) &&
    (payload.affectedRowsUnknown === undefined ||
      typeof payload.affectedRowsUnknown === "boolean") &&
    (payload.affectedRowsKind === undefined ||
      payload.affectedRowsKind === "processed-writes") &&
    (payload.responseMetadata === undefined ||
      isArrayOf(payload.responseMetadata, isRecord)) &&
    (payload.warnings === undefined || isArrayOf(payload.warnings, isString)) &&
    (payload.error === undefined ||
      (typeof payload.error === "string" && payload.error.trim() !== "")) &&
    (payload.resultSets === undefined ||
      (isArrayOf(payload.resultSets, isRecord) &&
        payload.resultSets.every(
          (set) => typeof set.id === "string" && hasResultRows(set),
        ))) &&
    (payload.missingCells === undefined ||
      (isArrayOf(payload.missingCells, isRecord) &&
        payload.missingCells.every(
          (cell) =>
            Number.isSafeInteger(cell.rowIndex) &&
            Number.isSafeInteger(cell.columnIndex),
        )))
  );
}

interface QueryViewControllerParams extends QueryDatabaseFields {
  panelId: string;
  connectionId: string;
  pinned?: boolean;
  initialTargetBinding?: QueryTargetBinding;
  queryRunStatus?: boolean;
  editorLanguage?: QueryEditorLanguage;
  editorPresentation?: QueryEditorPresentation;
  formatOnOpen?: boolean;
  initialIsBookmarked: boolean;
  initialQueryText: string;
}

function readQueryDraft(
  panelId: string,
  initialQueryText: string,
): {
  text: string;
  restored: boolean;
  activeConnectionId?: string;
} {
  const state = readWebviewState<Record<string, unknown>>({});
  const draft = state.queryDraft;
  if (
    draft !== null &&
    typeof draft === "object" &&
    (draft as { panelId?: unknown }).panelId === panelId &&
    typeof (draft as { text?: unknown }).text === "string"
  ) {
    const activeConnectionId = (draft as { activeConnectionId?: unknown })
      .activeConnectionId;
    return {
      text: (draft as { text: string }).text,
      restored: true,
      ...(typeof activeConnectionId === "string" ? { activeConnectionId } : {}),
    };
  }
  return { text: initialQueryText, restored: false };
}

export function useQueryViewController({
  panelId,
  connectionId,
  pinned = false,
  postgresDatabase,
  mssqlDatabase,
  initialTargetBinding,
  queryRunStatus = false,
  editorLanguage,
  editorPresentation,
  formatOnOpen,
  initialIsBookmarked,
  initialQueryText,
}: QueryViewControllerParams) {
  const [queryDraft] = useState(() =>
    readQueryDraft(panelId, initialQueryText),
  );
  const editorInitialValue = queryDraft.text;
  const initialActiveConnectionId =
    initialTargetBinding?.connectionId ??
    (pinned ? connectionId : (queryDraft.activeConnectionId ?? connectionId));
  const draftInitiallyBookmarked =
    initialIsBookmarked &&
    editorInitialValue.trim() === initialQueryText.trim() &&
    initialActiveConnectionId === connectionId;
  const editorRef = useRef<MonacoEditorHandle>(null);
  const containerRef = useRef<HTMLDivElement>(null);
  const [targetBinding, setTargetBinding] = useState(initialTargetBinding);
  const targetBindingRef = useRef(targetBinding);
  const pendingTargetChangeRef = useRef<{
    requestId: string;
    connectionId: string;
    sessionKey?: string | null;
  } | null>(null);
  const requestedTargetChangeRef = useRef(false);
  const [pendingTargetId, setPendingTargetId] = useState<string | null>(null);
  const [targetChangeError, setTargetChangeError] = useState(false);

  const status = useQueryStore((state) => state.status);
  const result = useQueryStore((state) => state.result);
  const { setRunning, setResult, setError, reset } = useQueryStore.getState();
  const {
    marker,
    markerRef,
    notice: runNotice,
    prepareRun,
    settle,
    markUnknown,
    acknowledgeUnknown,
  } = useQueryRunRecovery(panelId);
  const connections = useConnectionStore((state) => state.connections);
  const activeConnectionId = useConnectionStore(
    (state) => state.activeConnectionId,
  );
  const { setConnections, setActiveConnection } = useConnectionStore.getState();
  const setSchema = useSchemaStore((state) => state.setSchema);

  const schemaFetchedRef = useRef<Set<string>>(new Set());
  const schemaErrorsRef = useRef<Record<string, string>>({});
  const bookmarkedRef = useRef(draftInitiallyBookmarked);
  const bookmarkTextRef = useRef(editorInitialValue.trim());
  const bookmarkConnectionRef = useRef(connectionId);
  const bookmarkSequenceRef = useRef(0);
  const bookmarkCheckRef = useRef<string | null>(null);
  const pendingBookmarkRef = useRef<{
    requestId: string;
    queryText: string;
    connectionId: string;
  } | null>(null);
  const dragStartY = useRef(0);
  const dragStartH = useRef(DEFAULT_EDITOR_H);
  const didAutoFormat = useRef(queryDraft.restored);
  const didPlaceCursor = useRef(false);
  const blankQueryValidationRef = useRef(false);

  const [editorHeight, setEditorHeight] = useState(DEFAULT_EDITOR_H);
  const [isResizing, setIsResizing] = useState(false);
  const [connectionsLoaded, setConnectionsLoaded] = useState(false);
  const [bookmarked, setBookmarked] = useState(draftInitiallyBookmarked);
  const [bookmarking, setBookmarking] = useState(false);
  const [bookmarkError, setBookmarkError] = useState<string | null>(null);
  const [schemaErrors, setSchemaErrors] = useState<Record<string, string>>({});

  const invalidateBookmark = useCallback(() => {
    bookmarkCheckRef.current = null;
    pendingBookmarkRef.current = null;
    bookmarkedRef.current = false;
    setBookmarked(false);
    setBookmarking(false);
    setBookmarkError(null);
  }, []);

  const clearBlankQueryValidation = useCallback((queryText: string) => {
    if (!queryText.trim() || !blankQueryValidationRef.current) {
      return;
    }

    const queryState = useQueryStore.getState();
    if (
      queryState.status !== "error" ||
      queryState.result?.error !== BLANK_QUERY_VALIDATION_MESSAGE
    ) {
      blankQueryValidationRef.current = false;
      return;
    }

    blankQueryValidationRef.current = false;
    queryState.reset();
  }, []);

  useEffect(() => {
    const element = containerRef.current;
    if (!element) {
      return;
    }

    const usableHeight = element.clientHeight - TOOLBAR_H - DIVIDER_H;
    if (usableHeight > MIN_EDITOR_H * 2) {
      const nextHeight = Math.min(
        Math.round(usableHeight * DEFAULT_EDITOR_RATIO),
        Math.max(0, element.clientHeight - QUERY_EDITOR_RESERVED_HEIGHT),
      );
      setEditorHeight(nextHeight);
      dragStartH.current = nextHeight;
    }
  }, []);

  const resolvedConnectionId = pinned
    ? connectionId
    : activeConnectionId ||
      (connectionsLoaded ? "" : initialActiveConnectionId);
  useEffect(() => {
    if (bookmarkConnectionRef.current !== resolvedConnectionId) {
      bookmarkConnectionRef.current = resolvedConnectionId;
      invalidateBookmark();
    }
  }, [invalidateBookmark, resolvedConnectionId]);
  const activeConnection = connections.find(
    (connection) => connection.id === resolvedConnectionId,
  );
  const pinnedTargetUnavailable =
    pinned && connectionsLoaded && !activeConnection;
  const currentTargetAvailable = !!activeConnection?.targetSessionKey;
  const targetReviewRequired =
    !!targetBinding &&
    (!targetBinding.sessionKey ||
      (connectionsLoaded &&
        activeConnection?.targetSessionKey !== targetBinding.sessionKey));
  const activeSchema = useSchemaStore(
    (state) => state.schemaByConnection[resolvedConnectionId],
  );
  const schema: SchemaObject[] = targetReviewRequired
    ? []
    : (activeSchema ?? []);
  const editorState = resolveQueryEditorState({
    activeConnection,
    editorLanguage,
    editorPresentation,
    formatOnOpen,
    initialConnectionId: connectionId,
    resolvedConnectionId,
  });

  useEffect(() => {
    setActiveConnection(initialActiveConnectionId);
    postMessage("getConnections");
  }, [initialActiveConnectionId, setActiveConnection]);

  const matchesCurrentRunTarget = useCallback(
    (run: QueryRunIdentity) => {
      const binding = targetBindingRef.current;
      return (
        run.postgresDatabase === postgresDatabase &&
        run.mssqlDatabase === mssqlDatabase &&
        run.connectionId ===
          (binding?.connectionId ??
            (pinned
              ? connectionId
              : useConnectionStore.getState().activeConnectionId)) &&
        run.targetSessionKey === (binding?.sessionKey ?? null)
      );
    },
    [connectionId, mssqlDatabase, pinned, postgresDatabase],
  );

  useEffect(() => {
    const current = markerRef.current;
    if (current?.phase !== "pending") return;
    if (
      current.run.postgresDatabase !== postgresDatabase ||
      current.run.mssqlDatabase !== mssqlDatabase ||
      (pinned && current.run.connectionId !== connectionId)
    ) {
      markUnknown();
      return;
    }
    setRunning({
      operationId: current.run.operationId,
      connectionId: current.run.connectionId,
    });
  }, [
    connectionId,
    markUnknown,
    markerRef,
    mssqlDatabase,
    pinned,
    postgresDatabase,
    setRunning,
  ]);

  useEffect(() => {
    if (!resolvedConnectionId) {
      return;
    }

    if (schemaFetchedRef.current.has(resolvedConnectionId)) {
      return;
    }

    const cachedSchema =
      useSchemaStore.getState().schemaByConnection[resolvedConnectionId];
    if (
      cachedSchema !== undefined &&
      schemaErrorsRef.current[resolvedConnectionId] === undefined
    ) {
      schemaFetchedRef.current.add(resolvedConnectionId);
      return;
    }

    schemaFetchedRef.current.add(resolvedConnectionId);
    postMessage("getSchema", { connectionId: resolvedConnectionId });
  }, [resolvedConnectionId]);

  const handleConnectionChange = useCallback(
    (nextConnectionId: string) => {
      if (targetBindingRef.current) {
        if (!nextConnectionId) return;
        const sessionKey = useConnectionStore
          .getState()
          .connections.find(
            ({ id }) => id === nextConnectionId,
          )?.targetSessionKey;
        const requestId = crypto.randomUUID();
        requestedTargetChangeRef.current = true;
        pendingTargetChangeRef.current = {
          requestId,
          connectionId: nextConnectionId,
          sessionKey,
        };
        setPendingTargetId(nextConnectionId);
        setTargetChangeError(false);
        postMessage("activeConnectionChanged", {
          connectionId: nextConnectionId,
          requestId,
          ...(sessionKey ? { targetSessionKey: sessionKey } : {}),
        });
        return;
      }
      if (pinned) return;
      if (markerRef.current?.run.connectionId !== nextConnectionId)
        markUnknown();
      updateWebviewState((state) => ({
        ...state,
        queryDraft: {
          panelId,
          text: editorRef.current?.getValue() ?? editorInitialValue,
          activeConnectionId: nextConnectionId,
        },
      }));
      if (nextConnectionId !== bookmarkConnectionRef.current) {
        bookmarkConnectionRef.current = nextConnectionId;
        invalidateBookmark();
      }
      blankQueryValidationRef.current = false;
      reset();
      setActiveConnection(nextConnectionId);
      if (!nextConnectionId) return;
      postMessage("activeConnectionChanged", {
        connectionId: nextConnectionId,
      });

      const cachedSchema =
        useSchemaStore.getState().schemaByConnection[nextConnectionId];
      if (
        cachedSchema === undefined ||
        schemaErrorsRef.current[nextConnectionId] !== undefined
      ) {
        schemaFetchedRef.current.delete(nextConnectionId);
      }
    },
    [
      editorInitialValue,
      invalidateBookmark,
      markerRef,
      markUnknown,
      panelId,
      pinned,
      reset,
      setActiveConnection,
    ],
  );

  useEffect(() => {
    const applyTargetBinding = (binding: QueryTargetBinding) => {
      const previousBinding = targetBindingRef.current;
      const checkRunTarget = () => {
        const current = markerRef.current;
        if (
          current?.phase === "pending" &&
          !matchesCurrentRunTarget(current.run)
        ) {
          markUnknown();
        }
      };
      if (
        !previousBinding ||
        (previousBinding.connectionId === binding.connectionId &&
          previousBinding.sessionKey === binding.sessionKey)
      ) {
        checkRunTarget();
        return false;
      }
      targetBindingRef.current = binding;
      setTargetBinding(binding);
      checkRunTarget();
      didAutoFormat.current = true;
      updateWebviewState((state) => ({
        ...state,
        queryDraft: {
          panelId,
          text: editorRef.current?.getValue() ?? editorInitialValue,
          activeConnectionId: binding.connectionId,
          targetBinding: binding,
        },
      }));
      bookmarkConnectionRef.current = binding.connectionId;
      invalidateBookmark();
      blankQueryValidationRef.current = false;
      if (markerRef.current?.phase !== "pending") reset();
      setActiveConnection(binding.connectionId);
      schemaFetchedRef.current.delete(binding.connectionId);
      setSchema(binding.connectionId, []);
      return true;
    };
    const unsubscribeTarget = onMessage<unknown>(
      "queryTargetBinding",
      (payload) => {
        if (requestedTargetChangeRef.current) return;
        const binding = parseQueryTargetBinding(payload);
        // The host does not push a schema with this message (e.g. after a
        // webview reload, whose HTML still carries the first binding).
        if (binding && applyTargetBinding(binding)) {
          postMessage("getSchema", { connectionId: binding.connectionId });
        }
      },
    );
    const unsubscribeTargetChange = onMessage<unknown>(
      "queryTargetChangeResult",
      (input) => {
        const reply = parseQueryTargetChangeResult(input);
        const pending = pendingTargetChangeRef.current;
        if (
          !reply ||
          !pending ||
          reply.requestId !== pending.requestId ||
          (reply.accepted &&
            (reply.binding.connectionId !== pending.connectionId ||
              reply.binding.sessionKey !== pending.sessionKey))
        ) {
          return;
        }
        const bindingChanged = applyTargetBinding(reply.binding);
        if (!reply.accepted && bindingChanged) {
          postMessage("getSchema", {
            connectionId: reply.binding.connectionId,
          });
        }
        pendingTargetChangeRef.current = null;
        setPendingTargetId(null);
        setTargetChangeError(!reply.accepted);
      },
    );
    const unsubscribeResult = onMessage<unknown>("queryResult", (payload) => {
      const { activeOperation, status } = useQueryStore.getState();
      const current = markerRef.current;
      const operation =
        current?.run ??
        (status === "running" && !queryRunStatus ? activeOperation : null);
      if (
        !operation ||
        current?.phase === "unknown" ||
        !isRecord(payload) ||
        payload.operationId !== operation.operationId ||
        payload.connectionId !== operation.connectionId
      ) {
        return;
      }
      if (current && !matchesCurrentRunTarget(current.run)) return;
      const receivedRun = parseQueryRunIdentity(payload.run);
      const outcome = parseQueryRunOutcome(payload.runOutcome);
      if (
        queryRunStatus &&
        current &&
        (!receivedRun || !sameQueryRun(receivedRun, current.run) || !outcome)
      )
        return;
      blankQueryValidationRef.current = false;
      try {
        if (!isQueryResult(payload)) throw new Error(INVALID_QUERY_RESULT);
        if (payload.error && !hasQueryResultDetails(payload))
          setError(payload.error, readQueryErrorOutcome(payload));
        else setResult(payload);
      } catch {
        if (queryRunStatus && current) return;
        setError(INVALID_QUERY_RESULT);
        markUnknown();
        return;
      }
      if (current) settle(outcome ?? "completed");
    });

    const unsubscribeConnections = onMessage<ConnectionEntry[]>(
      "connections",
      (payload) => {
        const binding = targetBindingRef.current;
        const current = markerRef.current;
        if (
          current?.phase === "pending" &&
          !payload.some(
            ({ id, targetSessionKey }) =>
              id === current.run.connectionId &&
              (current.run.targetSessionKey === null ||
                targetSessionKey === current.run.targetSessionKey),
          )
        )
          markUnknown();
        if (
          binding &&
          (!binding.sessionKey ||
            payload.find(({ id }) => id === binding.connectionId)
              ?.targetSessionKey !== binding.sessionKey)
        ) {
          invalidateBookmark();
          const queryState = useQueryStore.getState();
          if (!current && queryState.status === "running") {
            setError(
              "The target changed during the query. If the query reached the previous target, it may have executed there.",
            );
          } else if (queryState.status === "success") {
            reset();
          }
        }
        const currentConnectionId =
          useConnectionStore.getState().activeConnectionId;
        if (
          !pinned &&
          !binding &&
          currentConnectionId &&
          !payload.some((connection) => connection.id === currentConnectionId)
        ) {
          invalidateBookmark();
          handleConnectionChange("");
        }
        setConnectionsLoaded(true);
        setConnections(payload);
      },
    );

    const unsubscribeSchema = onMessage<QuerySchemaPayload<SchemaObject>>(
      "schema",
      (payload) => {
        if (payload.error)
          schemaFetchedRef.current.delete(payload.connectionId);
        if (schemaErrorsRef.current[payload.connectionId] !== payload.error) {
          const { [payload.connectionId]: _previous, ...otherErrors } =
            schemaErrorsRef.current;
          schemaErrorsRef.current = payload.error
            ? { ...otherErrors, [payload.connectionId]: payload.error }
            : otherErrors;
          setSchemaErrors(schemaErrorsRef.current);
        }
        setSchema(payload.connectionId, payload.schema);
      },
    );

    const unsubscribeBookmark = onMessage<unknown>("bookmarkSaved", (input) => {
      const payload = parseBookmarkSavedPayload(input);
      const pending = pendingBookmarkRef.current;
      if (
        !payload ||
        !pending ||
        payload.requestId !== pending.requestId ||
        pending.queryText !== bookmarkTextRef.current ||
        pending.connectionId !==
          useConnectionStore.getState().activeConnectionId
      ) {
        return;
      }
      pendingBookmarkRef.current = null;
      setBookmarking(false);
      if (payload.ok) {
        bookmarkedRef.current = true;
        setBookmarked(true);
        setBookmarkError(null);
      } else {
        const detail = payload.error?.trim();
        setBookmarkError(
          detail
            ? `Failed to save bookmark: ${detail}`
            : "Failed to save bookmark.",
        );
      }
    });
    const checkBookmark = () => {
      const binding = targetBindingRef.current;
      const queryText = bookmarkTextRef.current;
      const bookmarkConnectionId =
        binding?.connectionId ??
        useConnectionStore.getState().activeConnectionId;
      if (!queryText || !bookmarkConnectionId || pendingBookmarkRef.current)
        return;
      const requestId = crypto.randomUUID();
      bookmarkCheckRef.current = requestId;
      postMessage("checkBookmark", {
        requestId,
        queryText,
        connectionId: bookmarkConnectionId,
        ...(binding?.sessionKey
          ? { targetSessionKey: binding.sessionKey }
          : {}),
      } satisfies QueryBookmarkPayload);
    };
    const unsubscribeBookmarksChanged = onMessage("bookmarksChanged", () => {
      if (bookmarkedRef.current) checkBookmark();
    });
    const unsubscribeBookmarkChecked = onMessage<unknown>(
      "bookmarkChecked",
      (input) => {
        if (
          !isRecord(input) ||
          typeof input.requestId !== "string" ||
          input.requestId !== bookmarkCheckRef.current ||
          typeof input.bookmarked !== "boolean"
        )
          return;
        bookmarkCheckRef.current = null;
        bookmarkedRef.current = input.bookmarked;
        setBookmarked(input.bookmarked);
      },
    );
    checkBookmark();

    return () => {
      unsubscribeTarget();
      unsubscribeTargetChange();
      unsubscribeResult();
      unsubscribeConnections();
      unsubscribeSchema();
      unsubscribeBookmark();
      unsubscribeBookmarksChanged();
      unsubscribeBookmarkChecked();
    };
  }, [
    editorInitialValue,
    handleConnectionChange,
    invalidateBookmark,
    markerRef,
    markUnknown,
    matchesCurrentRunTarget,
    panelId,
    pinned,
    queryRunStatus,
    reset,
    setActiveConnection,
    setConnections,
    setError,
    setResult,
    setSchema,
    settle,
  ]);

  useEffect(() => {
    if (
      !editorState.shouldFormatOnOpen ||
      !editorInitialValue ||
      didAutoFormat.current ||
      !editorState.canFormat ||
      targetReviewRequired ||
      (editorState.monacoLanguage === "sql" && !editorState.sqlDialect)
    ) {
      return;
    }

    if (connections.length === 0) {
      return;
    }

    didAutoFormat.current = true;
    requestAnimationFrame(() => {
      editorRef.current?.format(editorState.sqlDialect);

      requestAnimationFrame(() => {
        editorRef.current?.placeCursor();
      });
    });
  }, [
    connections.length,
    editorState.canFormat,
    editorState.monacoLanguage,
    editorState.shouldFormatOnOpen,
    editorState.sqlDialect,
    editorInitialValue,
    targetReviewRequired,
  ]);

  useEffect(() => {
    if (editorState.shouldFormatOnOpen || didPlaceCursor.current) {
      return;
    }

    didPlaceCursor.current = true;
    requestAnimationFrame(() => {
      editorRef.current?.placeCursor();
    });
  }, [editorState.shouldFormatOnOpen]);

  const canUseTarget = useCallback(
    (binding: QueryTargetBinding | undefined) => {
      if (pendingTargetChangeRef.current) return false;
      if (!binding) return !pinnedTargetUnavailable;
      return (
        connectionsLoaded &&
        !!binding.sessionKey &&
        useConnectionStore
          .getState()
          .connections.find(({ id }) => id === binding.connectionId)
          ?.targetSessionKey === binding.sessionKey
      );
    },
    [connectionsLoaded, pinnedTargetUnavailable],
  );

  const runWaitsForClipboardRef = useRef(false);
  const [runWaitsForClipboard, setRunWaitsForClipboard] = useState(false);
  const disconnectsAtClickRef = useRef<number | undefined>(undefined);
  const latestRef = useRef({ canUseTarget, executeQuery: () => {} });
  const executeQuery = useCallback(() => {
    if (runWaitsForClipboardRef.current) return;
    const binding = targetBindingRef.current;
    if (
      markerRef.current ||
      !canUseTarget(binding) ||
      useQueryStore.getState().status === "running"
    )
      return;
    const queryConnectionId =
      binding?.connectionId ??
      (pinned
        ? connectionId
        : useConnectionStore.getState().activeConnectionId);
    if (!queryConnectionId) return;
    const selectedText = editorRef.current?.getSelectionOrValue();
    if (selectedText === null) {
      blankQueryValidationRef.current = false;
      setError(MULTIPLE_SELECTIONS_MESSAGE);
      return;
    }
    // A paste or cut asked for before Run belongs to the statement. If it
    // fails, or the text, the selection or the target changes meanwhile,
    // nothing runs. Nor does anything run when it would be another part of the
    // text than at the click: a paste or cut can remove the selection, and then
    // the whole text would run.
    const runsWholeText = () =>
      editorRef.current?.getSelectionOrValue()?.trim() ===
      editorRef.current?.getValue().trim();
    const wholeAtClick = runsWholeText();
    const clipboard = editorRef.current?.finishClipboard(() =>
      setRunWaitsForClipboard(true),
    );
    if (clipboard) {
      runWaitsForClipboardRef.current = true;
      const { activeConnectionId, connections } = useConnectionStore.getState();
      const disconnectsAtClick = connections.find(
        ({ id }) => id === queryConnectionId,
      )?.disconnects;
      void clipboard.then((problem) => {
        runWaitsForClipboardRef.current = false;
        setRunWaitsForClipboard(false);
        const target = targetBindingRef.current;
        const sameTarget =
          target?.connectionId === binding?.connectionId &&
          target?.sessionKey === binding?.sessionKey &&
          useConnectionStore.getState().activeConnectionId ===
            activeConnectionId &&
          latestRef.current.canUseTarget(target);
        const selectionLost = wholeAtClick
          ? !runsWholeText()
          : editorRef.current?.getSelectionOrValue() !== selectedText;
        if (!problem && sameTarget && !selectionLost) {
          // The host compares it: only the host knows the current number.
          disconnectsAtClickRef.current = disconnectsAtClick;
          latestRef.current.executeQuery();
          disconnectsAtClickRef.current = undefined;
          return;
        }
        blankQueryValidationRef.current = false;
        setError(
          !problem && sameTarget
            ? "The paste or cut changed the selected text. The query did not run. Select it again: without a selection, the whole text runs."
            : `${problem ?? "The connection changed or became unavailable before the paste or cut was done."} The query did not run.`,
        );
      });
      return;
    }
    const queryText = selectedText?.trim() ?? "";
    if (!queryText) {
      blankQueryValidationRef.current = true;
      setError(BLANK_QUERY_VALIDATION_MESSAGE);
      return;
    }

    blankQueryValidationRef.current = false;
    const operation = {
      operationId: crypto.randomUUID(),
      connectionId: queryConnectionId,
    };
    const run: QueryRunIdentity = {
      ...operation,
      panelId,
      targetSessionKey: binding?.sessionKey ?? null,
      ...(postgresDatabase === undefined ? {} : { postgresDatabase }),
      ...(mssqlDatabase === undefined ? {} : { mssqlDatabase }),
    };
    const connection = useConnectionStore
      .getState()
      .connections.find(({ id }) => id === queryConnectionId);
    const database = postgresDatabase ?? mssqlDatabase ?? connection?.database;
    const pinnedEngine =
      postgresDatabase !== undefined
        ? "PostgreSQL"
        : mssqlDatabase !== undefined
          ? "SQL Server"
          : undefined;
    const engineSuffix =
      pinnedEngine && pinnedEngine !== connection?.name
        ? ` (${pinnedEngine})`
        : "";
    const name = connection
      ? queryConnectionName(connection)
      : queryConnectionId;
    const label =
      database === undefined
        ? name
        : `${name} / ${JSON.stringify(database)}${engineSuffix}`;
    if (
      !prepareRun(run, {
        name: connection?.name ?? queryConnectionId,
        label,
        database: connection?.database,
      })
    )
      return;
    setRunning(operation);
    try {
      postMessage("executeQuery", {
        ...operation,
        queryText,
        ...(binding?.sessionKey
          ? { targetSessionKey: binding.sessionKey }
          : {}),
        ...(queryRunStatus ? { run } : {}),
        ...(disconnectsAtClickRef.current === undefined
          ? {}
          : { disconnects: disconnectsAtClickRef.current }),
      });
    } catch {
      markUnknown();
    }
  }, [
    connectionId,
    canUseTarget,
    markerRef,
    markUnknown,
    mssqlDatabase,
    panelId,
    pinned,
    postgresDatabase,
    prepareRun,
    queryRunStatus,
    setError,
    setRunning,
  ]);

  useEffect(() => {
    latestRef.current = { canUseTarget, executeQuery };
  }, [canUseTarget, executeQuery]);

  const cancelQuery = useCallback(() => {
    const current = markerRef.current;
    const { activeOperation, status } = useQueryStore.getState();
    const operation =
      current?.run ??
      (status === "running" && !queryRunStatus ? activeOperation : null);
    if (
      !operation ||
      (current &&
        (current.phase !== "pending" || !matchesCurrentRunTarget(current.run)))
    )
      return;
    const { connectionId, operationId } = operation;
    try {
      postMessage("cancelQuery", {
        connectionId,
        operationId,
        ...(queryRunStatus && current ? { run: current.run } : {}),
      });
    } catch {}
  }, [markerRef, matchesCurrentRunTarget, queryRunStatus]);

  const clearQuery = useCallback(() => {
    editorRef.current?.clearValue();
  }, []);

  const formatQuery = useCallback(() => {
    if (!editorState.canFormat) {
      return;
    }

    const error = editorRef.current?.format(editorState.sqlDialect) ?? null;
    if (error) {
      blankQueryValidationRef.current = false;
      setError(`${editorState.formatErrorPrefix}: ${error}`);
    }
  }, [
    editorState.canFormat,
    editorState.formatErrorPrefix,
    editorState.sqlDialect,
    setError,
  ]);

  const handleBookmark = useCallback(() => {
    const binding = targetBindingRef.current;
    if (
      !canUseTarget(binding) ||
      bookmarkedRef.current ||
      pendingBookmarkRef.current
    ) {
      return;
    }

    const queryText = bookmarkTextRef.current;
    const bookmarkConnectionId =
      binding?.connectionId ??
      (pinned
        ? connectionId
        : useConnectionStore.getState().activeConnectionId);
    if (!queryText || !bookmarkConnectionId) {
      return;
    }

    const pending = {
      requestId: `${panelId}:bookmark:${++bookmarkSequenceRef.current}`,
      queryText,
      connectionId: bookmarkConnectionId,
      ...(binding?.sessionKey ? { targetSessionKey: binding.sessionKey } : {}),
    };
    pendingBookmarkRef.current = pending;
    bookmarkCheckRef.current = null;
    setBookmarkError(null);
    setBookmarking(true);
    postMessage("addBookmark", pending satisfies QueryBookmarkPayload);
  }, [connectionId, canUseTarget, panelId, pinned]);

  const handleEditorChange = useCallback(
    (value: string) => {
      didAutoFormat.current = true;
      updateWebviewState((state) => ({
        ...state,
        queryDraft: {
          panelId,
          text: value,
          activeConnectionId: resolvedConnectionId,
          ...(targetBindingRef.current
            ? { targetBinding: targetBindingRef.current }
            : {}),
        },
      }));
      bookmarkTextRef.current = value.trim();
      invalidateBookmark();
      clearBlankQueryValidation(
        editorRef.current?.getSelectionOrValue() ?? value,
      );
    },
    [
      clearBlankQueryValidation,
      invalidateBookmark,
      panelId,
      resolvedConnectionId,
    ],
  );

  const handleEditorSelectionChange = useCallback(() => {
    clearBlankQueryValidation(editorRef.current?.getSelectionOrValue() ?? "");
  }, [clearBlankQueryValidation]);

  const startResizing = useCallback(
    (event: React.MouseEvent<HTMLButtonElement>) => {
      event.preventDefault();
      dragStartY.current = event.clientY;
      const height = containerRef.current?.clientHeight ?? 600;
      dragStartH.current = Math.min(
        editorHeight,
        Math.max(0, height - QUERY_EDITOR_RESERVED_HEIGHT),
      );
      setIsResizing(true);
    },
    [editorHeight],
  );

  useEffect(() => {
    if (!isResizing) {
      return;
    }

    const handleMouseMove = (event: MouseEvent) => {
      const delta = event.clientY - dragStartY.current;
      const nextHeight = Math.max(MIN_EDITOR_H, dragStartH.current + delta);
      const maxHeight = Math.max(
        0,
        (containerRef.current?.clientHeight ?? 600) -
          QUERY_EDITOR_RESERVED_HEIGHT,
      );

      setEditorHeight(Math.min(nextHeight, maxHeight));
    };
    const handleMouseUp = () => {
      setIsResizing(false);
    };

    window.addEventListener("mousemove", handleMouseMove);
    window.addEventListener("mouseup", handleMouseUp);

    return () => {
      window.removeEventListener("mousemove", handleMouseMove);
      window.removeEventListener("mouseup", handleMouseUp);
    };
  }, [isResizing]);

  return {
    activeConnectionId: resolvedConnectionId,
    selectedConnectionId: pendingTargetId ?? resolvedConnectionId,
    targetChangePending: pendingTargetId !== null,
    targetChangeError,
    pinnedTargetUnavailable,
    targetReviewRequired,
    targetChecking: !!targetBinding && !connectionsLoaded,
    currentTargetAvailable,
    bookmarked,
    bookmarking,
    bookmarkError,
    connections,
    containerRef,
    editorHeight,
    editorRef,
    editorState,
    executeQuery,
    formatQuery,
    handleBookmark,
    handleConnectionChange,
    handleEditorChange,
    handleEditorSelectionChange,
    isResizing,
    result,
    schema,
    schemaError: schemaErrors[resolvedConnectionId] ?? null,
    schemaLoading:
      !!resolvedConnectionId &&
      connections.length > 0 &&
      activeSchema === undefined,
    startResizing,
    status: marker?.phase === "pending" ? ("running" as const) : status,
    unknownRun:
      marker?.phase === "unknown"
        ? { run: marker.run, target: marker.target }
        : null,
    connectionsLoaded,
    runNotice,
    runWaitsForClipboard,
    acknowledgeUnknown,
    clearQuery,
    cancelQuery,
    editorInitialValue,
  };
}
