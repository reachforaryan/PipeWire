import { useState } from "react";
import { Header } from "./components/Header";
import { KpiGrid } from "./components/KpiGrid";
import { RecentErrorsPanel } from "./components/RecentErrorsPanel";
import { StreamsTable } from "./components/StreamsTable";
import { useDashboardStream } from "./hooks/useDashboardStream";
import type { StreamFilter } from "./types/snapshot";

export function App() {
  const { snapshot, history, status, error } = useDashboardStream();
  const [filter, setFilter] = useState<StreamFilter>("all");

  return (
    <div className="app-shell">
      <Header
        status={status}
        snapshot={snapshot}
        filter={filter}
        onFilterChange={setFilter}
      />

      {error && status === "offline" && (
        <div className="banner-error" role="alert">
          Unable to reach PipeWire backend ({error}). Retrying automatically…
        </div>
      )}

      <main className="main-content">
        <KpiGrid snapshot={snapshot} history={history} />
        <StreamsTable
          streams={snapshot?.streams ?? []}
          filter={filter}
          hasSnapshot={snapshot !== null}
        />
        <RecentErrorsPanel
          errors={snapshot?.recent_errors ?? []}
          hasSnapshot={snapshot !== null}
        />
      </main>
    </div>
  );
}

export default App;
