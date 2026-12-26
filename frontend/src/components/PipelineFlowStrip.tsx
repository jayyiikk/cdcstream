import { ArrowRight, CheckCircle2, Database, Layers, Radio, ShieldCheck } from "lucide-react";
import type { ConsistencyReport, PipelineStatus } from "../types";

interface PipelineFlowStripProps {
  status: PipelineStatus | null;
  consistency: ConsistencyReport | null;
  pulseActive: boolean;
  onNavigate: (tab: "stream" | "partitions" | "consistency" | "dlt") => void;
}

export function PipelineFlowStrip({
  status,
  consistency,
  pulseActive,
  onNavigate,
}: PipelineFlowStripProps) {
  const nodes = [
    {
      id: "source",
      title: "WAL Source DB",
      metric: `${(status?.source_rows ?? 0).toLocaleString()} rows`,
      sub: "orders · WAL",
      icon: Database,
      tint: "bg-indigo-50 text-indigo-600 ring-indigo-200/80",
      onClick: () => onNavigate("stream"),
    },
    {
      id: "broker",
      title: "Kafka Broker",
      metric: `${(status?.processed_count ?? 0).toLocaleString()} msgs`,
      sub: "4 partitions",
      icon: Layers,
      tint: "bg-sky-50 text-sky-600 ring-sky-200/80",
      onClick: () => onNavigate("partitions"),
    },
    {
      id: "consumer",
      title: "Idempotent Sink",
      metric: `${(status?.deduplicated_count ?? 0).toLocaleString()} dedup`,
      sub: `${status?.dlt_count ?? 0} in DLT`,
      icon: ShieldCheck,
      tint: "bg-amber-50 text-amber-600 ring-amber-200/80",
      onClick: () => onNavigate("dlt"),
    },
    {
      id: "replica",
      title: "Replica & Audit",
      metric: `${(status?.replica_rows ?? 0).toLocaleString()} rows`,
      sub: consistency ? (consistency.consistent ? "SHA-256 OK" : "Drift!") : "Ready",
      icon: CheckCircle2,
      tint: "bg-emerald-50 text-emerald-600 ring-emerald-200/80",
      onClick: () => onNavigate("consistency"),
    },
    {
      id: "ws",
      title: "WS Fan-Out",
      metric: `${status?.active_ws_clients ?? 0} live`,
      sub: `p50 ${status?.lag_p50_ms ?? 0} ms`,
      icon: Radio,
      tint: "bg-violet-50 text-violet-600 ring-violet-200/80",
      onClick: () => onNavigate("stream"),
    },
  ];

  return (
    <div className="surface-card rounded-xl px-4 py-3">
      <div className="flex items-center justify-between gap-2 overflow-x-auto">
        {nodes.map((node, idx) => {
          const Icon = node.icon;
          return (
            <div key={node.id} className="flex min-w-0 flex-1 items-center gap-2">
              <button
                type="button"
                onClick={node.onClick}
                className="group flex min-w-[145px] flex-1 items-center gap-2.5 rounded-lg border border-slate-200/80 bg-slate-50/70 px-3 py-2 text-left transition-all hover:-translate-y-0.5 hover:border-indigo-300 hover:bg-white hover:shadow-sm"
              >
                <div
                  className={`flex h-8 w-8 shrink-0 items-center justify-center rounded-lg ring-1 ring-inset transition-transform group-hover:scale-105 ${node.tint}`}
                >
                  <Icon className="h-4 w-4" />
                </div>
                <div className="min-w-0">
                  <div className="truncate text-[11px] font-medium text-slate-500">{node.title}</div>
                  <div className="font-mono text-xs font-semibold tabular-nums text-slate-900">
                    {node.metric}
                  </div>
                  <div className="truncate font-mono text-[10px] text-slate-400">{node.sub}</div>
                </div>
              </button>
              {idx < nodes.length - 1 && (
                <div className="hidden shrink-0 items-center text-slate-300 xl:flex">
                  <svg width="26" height="12" viewBox="0 0 26 12" fill="none">
                    <line
                      x1="0"
                      y1="6"
                      x2="20"
                      y2="6"
                      stroke={pulseActive ? "#4F46E5" : "#CBD5E1"}
                      strokeWidth="1.75"
                      className={pulseActive ? "animate-flow-dash" : ""}
                    />
                    <ArrowRight className="hidden" />
                    <path
                      d="M17 2.5L21.5 6L17 9.5"
                      stroke={pulseActive ? "#4F46E5" : "#94A3B8"}
                      strokeWidth="1.6"
                      strokeLinecap="round"
                      strokeLinejoin="round"
                    />
                  </svg>
                </div>
              )}
            </div>
          );
        })}
      </div>
    </div>
  );
}
