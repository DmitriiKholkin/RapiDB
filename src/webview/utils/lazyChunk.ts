import { type ComponentType, createElement, useEffect, useState } from "react";

/** A module that the webview build emits as a separate chunk. */
export interface LazyChunk<T> {
  /** Starts the import() once; later calls return the same promise. */
  load(): Promise<T>;
  loaded(): T | undefined;
}

export function lazyChunk<T>(importChunk: () => Promise<T>): LazyChunk<T> {
  let module: T | undefined;
  let loading: Promise<T> | undefined;
  return {
    load() {
      loading ??= importChunk().then((value) => {
        module = value;
        return value;
      });
      return loading;
    },
    loaded: () => module,
  };
}

/**
 * The chunk's module, or undefined until it has loaded; the component then
 * renders again. Not Suspense: React 19 delays content that replaces a
 * Suspense fallback by up to 300 ms.
 */
export function useChunk<T>(chunk: LazyChunk<T>): T | undefined {
  const [module, setModule] = useState(() => {
    void chunk.load();
    return chunk.loaded();
  });
  const [failure, setFailure] = useState<{ error: unknown }>();
  useEffect(() => {
    if (module) return;
    let current = true;
    chunk.load().then(
      (value) => current && setModule(() => value),
      (error: unknown) => current && setFailure({ error }),
    );
    return () => {
      current = false;
    };
  }, [module, chunk]);
  if (failure) throw failure.error;
  return module;
}

/** A component from a chunk; renders nothing until the chunk has loaded. */
export function lazyComponent<M, P extends object>(
  chunk: LazyChunk<M>,
  pick: (module: M) => ComponentType<P>,
): ComponentType<P> {
  return function LazyComponent(props: P) {
    const module = useChunk(chunk);
    return module ? createElement(pick(module), props) : null;
  };
}
