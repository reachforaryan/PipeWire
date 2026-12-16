import type {
  ConnectionStatus,
  Snapshot,
  StreamFilter,
} from "../types/snapshot";
import { formatDuration, formatTimestamp } from "../utils/format";

interface HeaderProps {
  status: ConnectionStatus;
  snapshot: Snapshot | null;
  filter: StreamFilter;
  onFilterChange: (filter: StreamFilter) => void;
}

const FILTER_TABS: ReadonlyArray<{ id: StreamFilter; label: string }> = [
  { id: "all", label: "All" },
  { id: "active", label: "Active" },
  { id: "completed", label: "Completed" },
  { id: "cancelled", label: "Cancelled" },
  { id: "failed", label: "Failed" },
];

const STATUS_LABELS: Record<ConnectionStatus, string> = {
  connecting: "Connecting",
  live: "Live",
  reconnecting: "Reconnecting",
  offline: "Offline",
};

export function Header({
  status,
  snapshot,
  filter,
  onFilterChange,
}: HeaderProps) {
  const getFilterCount = (tab: StreamFilter): number | null => {
    if (!snapshot) return null;
    if (tab === "all") return snapshot.streams.length;
    return snapshot.state_counts[tab];
  };

  return (
    <header className="header">
      <div className="header-top">
        <div className="brand">
          <div className="brand-mark" aria-hidden="true">
            PW
          </div>
          <div>
            <h1 className="brand-title">PipeWire</h1>
            <p className="brand-subtitle">
              Real-Time Streaming &amp; Compression Observability
            </p>
          </div>
        </div>

        <div className="header-meta">
          {snapshot?.shutting_down && (
            <span className="pill pill-danger" role="status">
              Shutting Down
            </span>
          )}
          <span
            className={`pill status-pill status-${status}`}
            role="status"
            data-testid="connection-status"
          >
            <span className="status-dot" aria-hidden="true" />
            {STATUS_LABELS[status]}
          </span>
          <div className="meta-item">
            <span className="meta-label">Uptime</span>
            <span className="meta-value mono" data-testid="uptime-value">
              {snapshot ? formatDuration(snapshot.uptime_s) : "—"}
            </span>
          </div>
          <div className="meta-item">
            <span className="meta-label">Updated</span>
            <span className="meta-value mono">
              {snapshot ? formatTimestamp(snapshot.ts) : "—"}
            </span>
          </div>
        </div>
      </div>

      <nav className="filter-bar" aria-label="Filter streams by state">
        {FILTER_TABS.map((tab) => {
          const count = getFilterCount(tab.id);
          const isActive = filter === tab.id;
          return (
            <button
              key={tab.id}
              type="button"
              className={`filter-tab${isActive ? " is-active" : ""}`}
              aria-pressed={isActive}
              onClick={() => onFilterChange(tab.id)}
            >
              <span>{tab.label}</span>
              {count !== null && (
                <span className="filter-count mono">{count}</span>
              )}
            </button>
          );
        })}
      </nav>
    </header>
  );
}
