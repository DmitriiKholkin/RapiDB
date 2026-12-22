import { type ComponentType, createElement, useEffect, useState } from "react";
import { buildButtonStyle } from "./buttonStyles";

/** A module that the webview build emits as a separate chunk. */
export interface LazyChunk<T> {
  /** Share pending and successful imports; a rejection permits another attempt. */
  load(): Promise<T>;
  loaded(): T | undefined;
}

export function lazyChunk<T>(importChunk: () => Promise<T>): LazyChunk<T> {
  let module: T | undefined;
  let loading: Promise<T> | undefined;
  return {
    load() {
      if (!loading) {
        loading = importChunk();
        void loading.then(
          (value) => {
            module = value;
          },
          () => {
            loading = undefined;
          },
        );
      }
      return loading;
    },
    loaded: () => module,
  };
}

/**
 * The chunk's module, or undefined until it has loaded; the component then
 * renders again. Not Suspense: React 19 delays content that replaces a
 * Suspense fallback by up to 300 ms.
 * With needed = false nothing loads until a render passes true.
 */
export function useChunk<T>(chunk: LazyChunk<T>, needed = true) {
  // Subscribe to the exact attempt started during render, even if it failed
  // and left the cache before the effect ran.
  const [attempt, setAttempt] = useState(() =>
    needed ? chunk.load() : undefined,
  );
  const [module, setModule] = useState(() => chunk.loaded());
  const [failed, setFailed] = useState(false);
  if (needed && !attempt) setAttempt(chunk.load());
  useEffect(() => {
    if (module || !attempt) return;
    let current = true;
    attempt.then(
      (value) => current && setModule(() => value),
      (error: unknown) => {
        if (!current) return;
        console.error("[RapiDB] Failed to load webview module:", error);
        setFailed(true);
      },
    );
    return () => {
      current = false;
    };
  }, [module, attempt]);
  function retry() {
    setFailed(false);
    setAttempt(chunk.load());
  }
  return { module, retry: failed ? retry : undefined };
}

export function ChunkLoadError({ retry }: { retry: () => void }) {
  return createElement(
    "div",
    { role: "alert", style: { padding: 16 } },
    "Failed to load the view or its editor. ",
    createElement(
      "button",
      { type: "button", onClick: retry, style: buildButtonStyle("primary") },
      "Retry",
    ),
  );
}

/** A component from a chunk; renders nothing until the chunk has loaded. */
export function lazyComponent<M, P extends object>(
  chunk: LazyChunk<M>,
  pick: (module: M) => ComponentType<P>,
): ComponentType<P> {
  return function LazyComponent(props: P) {
    const { module, retry } = useChunk(chunk);
    if (retry) return createElement(ChunkLoadError, { retry });
    return module ? createElement(pick(module), props) : null;
  };
}
