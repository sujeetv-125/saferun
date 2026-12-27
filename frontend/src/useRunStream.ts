import { useCallback, useEffect, useRef, useState } from "react";
import type { RunEvent } from "./types";

export type StreamConnectionState =
  | "idle"
  | "connecting"
  | "live"
  | "reconnecting"
  | "ended"
  | "error";

export interface StreamErrorInfo {
  status: number | null;
  message: string;
}

export interface RunStreamState {
  connection: StreamConnectionState;
  events: RunEvent[];
  status: string | null;
  error: StreamErrorInfo | null;
  retry: () => void;
}

interface InternalStreamState {
  key: string;
  connection: StreamConnectionState;
  events: RunEvent[];
  status: string | null;
  error: StreamErrorInfo | null;
}

const EMPTY_STREAM_STATE: InternalStreamState = {
  key: "",
  connection: "idle",
  events: [],
  status: null,
  error: null,
};

function mergeEvents(existing: RunEvent[], incoming: RunEvent): RunEvent[] {
  if (existing.some((item) => item.id === incoming.id)) {
    return existing;
  }
  const next = [...existing, incoming];
  next.sort((a, b) => a.id - b.id);
  return next;
}

function formatProbeError(status: number, retryAfter: string | null): StreamErrorInfo {
  if (status === 401) {
    return {
      status: 401,
      message: "Session expired or unauthorized (401). Please sign in again and retry.",
    };
  }
  if (status === 404) {
    return {
      status: 404,
      message: "Run not found (404). It may not exist or belong to your session.",
    };
  }
  if (status === 429) {
    const waitHint = retryAfter ? ` Retry after ${retryAfter} s.` : "";
    return {
      status: 429,
      message: `Too many open event streams (429).${waitHint}`,
    };
  }
  if (status === 503) {
    return {
      status: 503,
      message: "Live event stream is temporarily unavailable (503).",
    };
  }
  return {
    status,
    message: `Live event stream closed with HTTP ${status}.`,
  };
}

export function mergeRunEventsById(
  first: ReadonlyArray<RunEvent>,
  second: ReadonlyArray<RunEvent>,
): RunEvent[] {
  const byId = new Map<number, RunEvent>();
  for (const event of first) {
    byId.set(event.id, event);
  }
  for (const event of second) {
    byId.set(event.id, event);
  }
  return Array.from(byId.values()).sort((a, b) => a.id - b.id);
}

interface UseRunStreamOptions {
  runId: string | null;
  onRefreshNeeded: (runId: string) => void;
  onUnauthorized?: () => void;
}

export function useRunStream({
  runId,
  onRefreshNeeded,
  onUnauthorized,
}: UseRunStreamOptions): RunStreamState {
  const [retryNonce, setRetryNonce] = useState(0);
  const [streamState, setStreamState] = useState<InternalStreamState>(EMPTY_STREAM_STATE);

  const onRefreshRef = useRef(onRefreshNeeded);
  const onUnauthorizedRef = useRef(onUnauthorized);
  useEffect(() => {
    onRefreshRef.current = onRefreshNeeded;
    onUnauthorizedRef.current = onUnauthorized;
  }, [onRefreshNeeded, onUnauthorized]);

  const retry = useCallback(() => {
    setRetryNonce((value) => value + 1);
  }, []);

  const streamKey = runId ? `${runId}:${retryNonce}` : "";

  useEffect(() => {
    if (!runId) {
      return;
    }

    const activeRunId = runId;
    const activeKey = `${activeRunId}:${retryNonce}`;
    let disposed = false;
    let closedByClient = false;
    let probeController: AbortController | null = null;
    const seenIds = new Set<number>();

    const updateForKey = (updater: (prev: InternalStreamState) => InternalStreamState) => {
      setStreamState((prev) => {
        const base =
          prev.key === activeKey
            ? prev
            : {
                key: activeKey,
                connection: "connecting" as StreamConnectionState,
                events: [],
                status: null,
                error: null,
              };
        return updater(base);
      });
    };

    const source = new EventSource(`/runs/${encodeURIComponent(activeRunId)}/events`, {
      withCredentials: true,
    });

    const handleOpen = () => {
      if (disposed || closedByClient) {
        return;
      }
      updateForKey((prev) => ({
        ...prev,
        connection: "live",
        error: null,
      }));
    };

    const handleStatus = (evt: MessageEvent<string>) => {
      if (disposed || closedByClient) {
        return;
      }
      try {
        const parsed = JSON.parse(evt.data) as { status?: unknown };
        if (typeof parsed.status === "string") {
          const nextStatus = parsed.status;
          updateForKey((prev) => ({
            ...prev,
            connection: prev.connection === "connecting" ? "live" : prev.connection,
            status: nextStatus,
          }));
          onRefreshRef.current(activeRunId);
        }
      } catch {
        // Ignore malformed frame data.
      }
    };

    const handleRunEvent = (evt: MessageEvent<string>) => {
      if (disposed || closedByClient) {
        return;
      }
      try {
        const parsed = JSON.parse(evt.data) as Partial<RunEvent>;
        const idFromFrame =
          evt.lastEventId && /^\d+$/.test(evt.lastEventId)
            ? Number(evt.lastEventId)
            : undefined;
        const eventId =
          typeof parsed.id === "number" && Number.isInteger(parsed.id)
            ? parsed.id
            : idFromFrame;
        if (
          eventId === undefined ||
          typeof parsed.type !== "string" ||
          typeof parsed.created_at !== "string"
        ) {
          return;
        }
        if (seenIds.has(eventId)) {
          return;
        }
        seenIds.add(eventId);
        const item: RunEvent = {
          id: eventId,
          type: parsed.type,
          created_at: parsed.created_at,
        };
        updateForKey((prev) => ({
          ...prev,
          connection: prev.connection === "connecting" ? "live" : prev.connection,
          events: mergeEvents(prev.events, item),
        }));
        onRefreshRef.current(activeRunId);
      } catch {
        // Ignore malformed frame data.
      }
    };

    const handleEnd = (evt: MessageEvent<string>) => {
      if (disposed || closedByClient) {
        return;
      }
      closedByClient = true;
      source.close();
      let finalStatus: string | undefined;
      try {
        const parsed = JSON.parse(evt.data) as { status?: unknown };
        if (typeof parsed.status === "string") {
          finalStatus = parsed.status;
        }
      } catch {
        // Ignore malformed frame data.
      }
      updateForKey((prev) => ({
        ...prev,
        status: finalStatus ?? prev.status,
        connection: "ended",
        error: null,
      }));
      onRefreshRef.current(activeRunId);
    };

    const probeClosedStreamStatus = async () => {
      probeController = new AbortController();
      try {
        const res = await fetch(`/runs/${encodeURIComponent(activeRunId)}/events`, {
          method: "GET",
          credentials: "same-origin",
          cache: "no-store",
          signal: probeController.signal,
        });
        if (res.ok) {
          // Immediately abort so we do not hold an extra SSE stream slot.
          probeController.abort();
          if (!disposed) {
            updateForKey((prev) => ({
              ...prev,
              connection: "error",
              error: {
                status: null,
                message: "Live event stream closed unexpectedly. You can retry connecting.",
              },
            }));
          }
          return;
        }
        const info = formatProbeError(res.status, res.headers.get("Retry-After"));
        if (!disposed) {
          updateForKey((prev) => ({
            ...prev,
            connection: "error",
            error: info,
          }));
          if (res.status === 401 && onUnauthorizedRef.current) {
            onUnauthorizedRef.current();
          }
        }
      } catch (err) {
        if (err instanceof DOMException && err.name === "AbortError") {
          return;
        }
        if (!disposed) {
          updateForKey((prev) => ({
            ...prev,
            connection: "error",
            error: {
              status: null,
              message: "Live event stream disconnected. You can retry connecting.",
            },
          }));
        }
      }
    };

    const handleError = () => {
      if (disposed || closedByClient) {
        return;
      }
      if (source.readyState === EventSource.CLOSED) {
        closedByClient = true;
        source.close();
        updateForKey((prev) => ({
          ...prev,
          connection: "error",
          error: {
            status: null,
            message: "Live event stream stopped. Checking reason…",
          },
        }));
        void probeClosedStreamStatus();
      } else {
        updateForKey((prev) => ({
          ...prev,
          connection: "reconnecting",
        }));
      }
    };

    source.addEventListener("open", handleOpen);
    source.addEventListener("status", handleStatus as EventListener);
    source.addEventListener("run_event", handleRunEvent as EventListener);
    source.addEventListener("end", handleEnd as EventListener);
    source.addEventListener("error", handleError);

    return () => {
      disposed = true;
      closedByClient = true;
      probeController?.abort();
      source.removeEventListener("open", handleOpen);
      source.removeEventListener("status", handleStatus as EventListener);
      source.removeEventListener("run_event", handleRunEvent as EventListener);
      source.removeEventListener("end", handleEnd as EventListener);
      source.removeEventListener("error", handleError);
      source.close();
    };
  }, [runId, retryNonce]);

  if (!runId) {
    return {
      connection: "idle",
      events: [],
      status: null,
      error: null,
      retry,
    };
  }

  if (streamState.key !== streamKey) {
    return {
      connection: "connecting",
      events: [],
      status: null,
      error: null,
      retry,
    };
  }

  return {
    connection: streamState.connection,
    events: streamState.events,
    status: streamState.status,
    error: streamState.error,
    retry,
  };
}
