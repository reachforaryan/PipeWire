import type { RecentError } from "../types/snapshot";
import { formatTimestamp } from "../utils/format";

interface RecentErrorsPanelProps {
  errors: RecentError[];
  hasSnapshot: boolean;
}

export function RecentErrorsPanel({
  errors,
  hasSnapshot,
}: RecentErrorsPanelProps) {
  return (
    <section className="panel" aria-label="Recent Errors and Disconnects">
      <div className="panel-header">
        <h2 className="panel-title">Recent Errors &amp; Disconnects</h2>
        <span className="panel-count mono">{errors.length} recorded</span>
      </div>

      {!hasSnapshot ? (
        <div className="empty-state">Waiting for error telemetry…</div>
      ) : errors.length === 0 ? (
        <div className="empty-state">No errors or disconnects recorded.</div>
      ) : (
        <ul className="error-list">
          {errors.map((err, idx) => (
            <li
              key={`${err.ts}-${err.stream_id ?? "global"}-${err.code}-${idx}`}
              className="error-item"
            >
              <span className="error-ts mono">{formatTimestamp(err.ts)}</span>
              <span className="error-code mono">{err.code}</span>
              <span className="error-stream mono">
                {err.stream_id ?? "server"}
              </span>
              <span className="error-msg">{err.message}</span>
            </li>
          ))}
        </ul>
      )}
    </section>
  );
}
