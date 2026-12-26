import { ArrowUpRight } from "lucide-react";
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
  return (
    <div className="grid grid-cols-2 gap-3.5 lg:grid-cols-4">
      {/* Card 1: Calm Charcoal Anchor (#14161A) */}
      <button
        type="button"
        onClick={() => onNavigate("partitions")}
        className="group flex flex-col justify-between rounded-3xl bg-[#14161a] p-5 text-left text-white transition-transform duration-150 hover:-translate-y-0.5"
      >
        <div className="flex items-center justify-between">
          <span className="font-mono text-[11px] font-medium text-neutral-400">01 · Kafka Broker</span>
          <ArrowUpRight className="h-4 w-4 text-neutral-500 transition-colors group-hover:text-white" />
        </div>
        <div className="mt-3.5">
          <div className="font-display text-3xl font-extrabold leading-none tabular-nums">
            {(status?.processed_count ?? 0).toLocaleString()}
          </div>
          <div className="mt-2 flex items-center justify-between text-xs text-neutral-400">
            <span>Applied WAL events</span>
            <span className={`font-mono text-[11px] ${pulseActive ? "text-emerald-400" : "text-neutral-500"}`}>
              4 partitions
            </span>
          </div>
        </div>
      </button>

      {/* Card 2: Soft Elevated White */}
      <button
        type="button"
        onClick={() => onNavigate("stream")}
        className="group flex flex-col justify-between rounded-3xl border border-neutral-200/90 bg-white p-5 text-left text-[#14161a] transition-all duration-150 hover:-translate-y-0.5 hover:border-neutral-300"
      >
        <div className="flex items-center justify-between">
          <span className="flex items-center gap-1.5 font-mono text-[11px] font-medium text-neutral-500">
            <span className="h-2 w-2 rounded-full bg-amber-500" />
            02 · Idempotent Sink
          </span>
          <ArrowUpRight className="h-4 w-4 text-neutral-400 transition-colors group-hover:text-[#14161a]" />
        </div>
        <div className="mt-3.5">
          <div className="font-display text-3xl font-extrabold leading-none tabular-nums">
            {(status?.deduplicated_count ?? 0).toLocaleString()}
          </div>
          <div className="mt-2 flex items-center justify-between text-xs text-neutral-500">
            <span>Replays deduplicated</span>
            <span className="font-mono text-[11px] text-neutral-400">LSN guard</span>
          </div>
        </div>
      </button>

      {/* Card 3: Soft Elevated White (only red dot if DLT > 0) */}
      <button
        type="button"
        onClick={() => onNavigate("dlt")}
        className="group flex flex-col justify-between rounded-3xl border border-neutral-200/90 bg-white p-5 text-left text-[#14161a] transition-all duration-150 hover:-translate-y-0.5 hover:border-neutral-300"
      >
        <div className="flex items-center justify-between">
          <span className="flex items-center gap-1.5 font-mono text-[11px] font-medium text-neutral-500">
            <span
              className={`h-2 w-2 rounded-full ${(status?.dlt_count ?? 0) > 0 ? "bg-[#d9381e]" : "bg-neutral-300"}`}
            />
            03 · Dead-Letter Topic
          </span>
          <ArrowUpRight className="h-4 w-4 text-neutral-400 transition-colors group-hover:text-[#14161a]" />
        </div>
        <div className="mt-3.5">
          <div className="font-display text-3xl font-extrabold leading-none tabular-nums">
            {(status?.dlt_count ?? 0).toLocaleString()}
          </div>
          <div className="mt-2 flex items-center justify-between text-xs text-neutral-500">
            <span>Quarantined envelopes</span>
            <span className="font-mono text-[11px] text-neutral-400">orders.dlt</span>
          </div>
        </div>
      </button>

      {/* Card 4: Soft Elevated White */}
      <button
        type="button"
        onClick={() => onNavigate("consistency")}
        className="group flex flex-col justify-between rounded-3xl border border-neutral-200/90 bg-white p-5 text-left text-[#14161a] transition-all duration-150 hover:-translate-y-0.5 hover:border-neutral-300"
      >
        <div className="flex items-center justify-between">
          <span className="flex items-center gap-1.5 font-mono text-[11px] font-medium text-neutral-500">
            <span
              className={`h-2 w-2 rounded-full ${
                consistency ? (consistency.consistent ? "bg-emerald-600" : "bg-[#d9381e]") : "bg-emerald-500"
              }`}
            />
            04 · Replica &amp; SHA-256
          </span>
          <ArrowUpRight className="h-4 w-4 text-neutral-400 transition-colors group-hover:text-[#14161a]" />
        </div>
        <div className="mt-3.5">
          <div className="font-display text-3xl font-extrabold leading-none tabular-nums">
            {(status?.replica_rows ?? 0).toLocaleString()}
          </div>
          <div className="mt-2 flex items-center justify-between text-xs text-neutral-500">
            <span>
              {consistency ? (consistency.consistent ? "100% SHA-256 match" : "Drift detected") : "Live replica rows"}
            </span>
            <span className="font-mono text-[11px] text-neutral-400">p50 {status?.lag_p50_ms ?? 0}ms</span>
          </div>
        </div>
      </button>
    </div>
  );
}
