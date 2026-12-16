import { useEffect, useRef, useState } from "react";
import type {
  ConnectionStatus,
  HistoryPoint,
  Snapshot,
} from "../types/snapshot";

const MAX_HISTORY = 60;
const INITIAL_BACKOFF_MS = 500;
const MAX_BACKOFF_MS = 10_000;
const POLL_INTERVAL_MS = 2_000;

export interface DashboardStreamState {
  snapshot: Snapshot | null;
  history: HistoryPoint[];
  status: ConnectionStatus;
  error: string | null;
}

function getWebSocketUrl(): string {
  const configured = import.meta.env.VITE_WS_URL as string | undefined;
  if (configured && configured.trim().length > 0) {
    return configured.trim();
  }
  const protocol = window.location.protocol === "https:" ? "wss:" : "ws:";
  return `${protocol}//${window.location.host}/ws/dashboard`;
}

function toHistoryPoint(snap: Snapshot): HistoryPoint {
  return {
    ts: snap.ts,
    bytesInPerS: snap.rates.bytes_in_per_s,
    bytesOutPerS: snap.rates.bytes_out_per_s,
    rssBytes: snap.process.rss_bytes,
    cpuPercent: snap.process.cpu_percent,
  };
}

function isSnapshot(value: unknown): value is Snapshot {
  if (typeof value !== "object" || value === null) return false;
  const candidate = value as Record<string, unknown>;
  return (
    typeof candidate.ts === "number" &&
    typeof candidate.uptime_s === "number" &&
    typeof candidate.totals === "object" &&
    candidate.totals !== null &&
    Array.isArray(candidate.streams) &&
    Array.isArray(candidate.recent_errors)
  );
}

export function useDashboardStream(): DashboardStreamState {
  const [snapshot, setSnapshot] = useState<Snapshot | null>(null);
  const [history, setHistory] = useState<HistoryPoint[]>([]);
  const [status, setStatus] = useState<ConnectionStatus>("connecting");
  const [error, setError] = useState<string | null>(null);

  const wsRef = useRef<WebSocket | null>(null);
  const reconnectTimerRef = useRef<number | null>(null);
  const pollTimerRef = useRef<number | null>(null);
  const backoffRef = useRef<number>(INITIAL_BACKOFF_MS);
  const hasConnectedRef = useRef<boolean>(false);

  useEffect(() => {
    let active = true;
    const abortController = new AbortController();

    const applySnapshot = (next: Snapshot) => {
      if (!active) return;
      setSnapshot(next);
      setError(null);
      setHistory((prev) => {
        const point = toHistoryPoint(next);
        if (prev.length > 0 && prev[prev.length - 1].ts === point.ts) {
          return prev;
        }
        const updated = [...prev, point];
        return updated.length > MAX_HISTORY
          ? updated.slice(updated.length - MAX_HISTORY)
          : updated;
      });
    };

    const fetchSnapshot = async (): Promise<boolean> => {
      try {
        const response = await fetch("/api/snapshot", {
          signal: abortController.signal,
          headers: { Accept: "application/json" },
        });
        if (!response.ok) {
          throw new Error(`HTTP ${response.status}`);
        }
        const data: unknown = await response.json();
        if (isSnapshot(data)) {
          applySnapshot(data);
          return true;
        }
        return false;
      } catch (err) {
        if (!active) return false;
        if (err instanceof DOMException && err.name === "AbortError") {
          return false;
        }
        setError(err instanceof Error ? err.message : "Failed to fetch snapshot");
        return false;
      }
    };

    const stopPolling = () => {
      if (pollTimerRef.current !== null) {
        window.clearInterval(pollTimerRef.current);
        pollTimerRef.current = null;
      }
    };

    const startPolling = () => {
      if (pollTimerRef.current !== null) return;
      pollTimerRef.current = window.setInterval(() => {
        void fetchSnapshot().then((ok) => {
          if (!active) return;
          if (!ok && wsRef.current?.readyState !== WebSocket.OPEN) {
            setStatus("offline");
          }
        });
      }, POLL_INTERVAL_MS);
    };

    const scheduleReconnect = () => {
      if (!active || reconnectTimerRef.current !== null) return;
      const delay = backoffRef.current;
      backoffRef.current = Math.min(delay * 2, MAX_BACKOFF_MS);
      reconnectTimerRef.current = window.setTimeout(() => {
        reconnectTimerRef.current = null;
        connectWebSocket();
      }, delay);
    };

    const connectWebSocket = () => {
      if (!active) return;
      if (typeof WebSocket === "undefined") {
        setStatus("offline");
        startPolling();
        return;
      }

      setStatus(hasConnectedRef.current ? "reconnecting" : "connecting");

      try {
        const ws = new WebSocket(getWebSocketUrl());
        wsRef.current = ws;

        ws.onopen = () => {
          if (!active) {
            ws.close();
            return;
          }
          hasConnectedRef.current = true;
          backoffRef.current = INITIAL_BACKOFF_MS;
          setStatus("live");
          setError(null);
          stopPolling();
        };

        ws.onmessage = (event: MessageEvent<string>) => {
          if (!active) return;
          try {
            const parsed: unknown = JSON.parse(event.data);
            if (isSnapshot(parsed)) {
              applySnapshot(parsed);
            }
          } catch {
            // Ignore malformed frames
          }
        };

        ws.onerror = () => {
          if (!active) return;
          setStatus(hasConnectedRef.current ? "reconnecting" : "offline");
        };

        ws.onclose = () => {
          if (!active) return;
          wsRef.current = null;
          setStatus(hasConnectedRef.current ? "reconnecting" : "offline");
          startPolling();
          scheduleReconnect();
        };
      } catch {
        setStatus("offline");
        startPolling();
        scheduleReconnect();
      }
    };

    void fetchSnapshot();
    connectWebSocket();

    return () => {
      active = false;
      abortController.abort();
      stopPolling();
      if (reconnectTimerRef.current !== null) {
        window.clearTimeout(reconnectTimerRef.current);
        reconnectTimerRef.current = null;
      }
      if (wsRef.current !== null) {
        wsRef.current.onclose = null;
        wsRef.current.onerror = null;
        wsRef.current.onmessage = null;
        wsRef.current.onopen = null;
        wsRef.current.close();
        wsRef.current = null;
      }
    };
  }, []);

  return { snapshot, history, status, error };
}
