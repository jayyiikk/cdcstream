import type { PipelineStatus } from "../types";

interface PartitionsViewProps {
  status: PipelineStatus | null;
}

export function PartitionsView({ status }: PartitionsViewProps) {
  const counts = status?.partition_counts ?? { "0": 0, "1": 0, "2": 0, "3": 0 };
  const entries = Object.entries(counts).sort(([a], [b]) => Number(a) - Number(b));
  const total = entries.reduce((sum, [, v]) => sum + v, 0);
  const maxVal = Math.max(1, ...entries.map(([, v]) => v));

  return (
    <div className="mx-auto max-w-4xl space-y-6 p-6">
      <div>
        <h2 className="text-base font-semibold text-slate-900">Topic Partitions &amp; Key Distribution</h2>
        <p className="mt-1 text-xs text-slate-600">
          Events on <code className="rounded bg-slate-100 px-1 py-0.5 text-slate-800">cdc.orders</code> are partitioned by{" "}
          <code className="rounded bg-slate-100 px-1 py-0.5 text-slate-800">blake2b(order_id) % 4</code> so mutations to the same primary key always land on the same partition in strict LSN order.
        </p>
      </div>

      <div className="overflow-hidden rounded-lg border border-slate-200 bg-white">
        <table className="w-full text-left text-xs">
          <thead className="border-b border-slate-200 bg-slate-50 text-slate-500">
            <tr>
              <th className="px-4 py-2.5 font-medium">Partition</th>
              <th className="px-4 py-2.5 font-medium">Broker Offset</th>
              <th className="px-4 py-2.5 font-medium">Share</th>
              <th className="w-1/2 px-4 py-2.5 font-medium">Load Distribution</th>
            </tr>
          </thead>
          <tbody className="divide-y divide-slate-100">
            {entries.map(([pid, cnt]) => {
              const share = total > 0 ? ((cnt / total) * 100).toFixed(1) : "0.0";
              const widthPct = Math.round((cnt / maxVal) * 100);
              return (
                <tr key={pid} className="hover:bg-slate-50/70">
                  <td className="px-4 py-3 font-mono font-semibold text-slate-900">Partition {pid}</td>
                  <td className="px-4 py-3 font-mono tabular-nums text-slate-700">{cnt.toLocaleString()}</td>
                  <td className="px-4 py-3 font-mono tabular-nums text-slate-600">{share}%</td>
                  <td className="px-4 py-3">
                    <div className="h-2 w-full overflow-hidden rounded-full bg-slate-100">
                      <div
                        className="h-full rounded-full bg-blue-600 transition-all duration-200"
                        style={{ width: `${widthPct}%` }}
                      />
                    </div>
                  </td>
                </tr>
              );
            })}
          </tbody>
        </table>
      </div>

      <div className="rounded-lg border border-slate-200 bg-slate-50/70 p-4">
        <h3 className="text-xs font-semibold text-slate-700">Consumer Lag Percentiles</h3>
        <div className="mt-3 grid grid-cols-3 gap-4 border-t border-slate-200 pt-3">
          <div>
            <div className="text-[11px] text-slate-500">p50 Median Lag</div>
            <div className="mt-0.5 font-mono text-lg font-semibold tabular-nums text-slate-900">
              {status ? `${status.lag_p50_ms} ms` : "—"}
            </div>
          </div>
          <div>
            <div className="text-[11px] text-slate-500">p95 Tail Lag</div>
            <div className="mt-0.5 font-mono text-lg font-semibold tabular-nums text-slate-900">
              {status ? `${status.lag_p95_ms} ms` : "—"}
            </div>
          </div>
          <div>
            <div className="text-[11px] text-slate-500">WS Backpressure Drops</div>
            <div className="mt-0.5 font-mono text-lg font-semibold tabular-nums text-slate-900">
              {status ? status.ws_backpressure_drops.toLocaleString() : "—"}
            </div>
          </div>
        </div>
      </div>
    </div>
  );
}
