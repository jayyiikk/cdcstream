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
    <div className="grid grid-cols-2 gap-4 lg:grid-cols-4">
      {/* Card 1: Brand Black (#030405) */}
      <button
        type="button"
        onClick={() => onNavigate("partitions")}
        className="group flex flex-col justify-between rounded-[1.75rem] bg-[#030405] p-6 text-left text-white transition-transform duration-200 hover:-translate-y-1"
      >
        <div className="flex items-center justify-between">
          <span className="font-mono text-[11px] font-semibold uppercase tracking-widest text-neutral-400">
            01 · Kafka Broker
          </span>
          <ArrowUpRight className="h-4 w-4 text-neutral-500 transition-transform group-hover:translate-x-0.5 group-hover:-translate-y-0.5 group-hover:text-[#dbfa00]" />
        </div>
        <div className="mt-4">
          <div className="font-display text-4xl font-black leading-none tabular-nums">
            {(status?.processed_count ?? 0).toLocaleString()}
          </div>
          <div className="mt-2 flex items-center justify-between text-xs text-neutral-400">
            <span>Applied WAL events</span>
            <span className={`font-mono text-[11px] ${pulseActive ? "text-[#dbfa00]" : "text-neutral-500"}`}>
              4 partitions
            </span>
          </div>
        </div>
      </button>

      {/* Card 2: Brand Acid Yellow (#dbfa00) */}
      <button
        type="button"
        onClick={() => onNavigate("stream")}
        className="group flex flex-col justify-between rounded-[1.75rem] bg-[#dbfa00] p-6 text-left text-[#030405] transition-transform duration-200 hover:-translate-y-1"
      >
        <div className="flex items-center justify-between">
          <span className="font-mono text-[11px] font-bold uppercase tracking-widest text-[#030405]/70">
            02 · Idempotent Sink
          </span>
          <ArrowUpRight className="h-4 w-4 text-[#030405]/60 transition-transform group-hover:translate-x-0.5 group-hover:-translate-y-0.5 group-hover:text-[#030405]" />
        </div>
        <div className="mt-4">
          <div className="font-display text-4xl font-black leading-none tabular-nums">
            {(status?.deduplicated_count ?? 0).toLocaleString()}
          </div>
          <div className="mt-2 flex items-center justify-between text-xs font-medium text-[#030405]/75">
            <span>Replays deduplicated</span>
            <span className="font-mono text-[11px] font-bold">LSN guard</span>
          </div>
        </div>
      </button>

      {/* Card 3: Brand Vermilion Red (#f33615) */}
      <button
        type="button"
        onClick={() => onNavigate("dlt")}
        className="group flex flex-col justify-between rounded-[1.75rem] bg-[#f33615] p-6 text-left text-white transition-transform duration-200 hover:-translate-y-1"
      >
        <div className="flex items-center justify-between">
          <span className="font-mono text-[11px] font-bold uppercase tracking-widest text-white/80">
            03 · Dead-Letter Topic
          </span>
          <ArrowUpRight className="h-4 w-4 text-white/75 transition-transform group-hover:translate-x-0.5 group-hover:-translate-y-0.5 group-hover:text-white" />
        </div>
        <div className="mt-4">
          <div className="font-display text-4xl font-black leading-none tabular-nums">
            {(status?.dlt_count ?? 0).toLocaleString()}
          </div>
          <div className="mt-2 flex items-center justify-between text-xs text-white/85">
            <span>Quarantined envelopes</span>
            <span className="font-mono text-[11px]">orders.dlt</span>
          </div>
        </div>
      </button>

      {/* Card 4: Crisp White with Bold 2px Border */}
      <button
        type="button"
        onClick={() => onNavigate("consistency")}
        className="group flex flex-col justify-between rounded-[1.75rem] border-2 border-[#030405] bg-white p-6 text-left text-[#030405] transition-transform duration-200 hover:-translate-y-1"
      >
        <div className="flex items-center justify-between">
          <span className="font-mono text-[11px] font-bold uppercase tracking-widest text-[#f33615]">
            04 · Replica &amp; SHA-256
          </span>
          <ArrowUpRight className="h-4 w-4 text-[#030405]/50 transition-transform group-hover:translate-x-0.5 group-hover:-translate-y-0.5 group-hover:text-[#f33615]" />
        </div>
        <div className="mt-4">
          <div className="font-display text-4xl font-black leading-none tabular-nums">
            {(status?.replica_rows ?? 0).toLocaleString()}
          </div>
          <div className="mt-2 flex items-center justify-between text-xs font-medium text-neutral-600">
            <span>{consistency ? (consistency.consistent ? "100% SHA-256 match" : "Drift detected") : "Live replica rows"}</span>
            <span className="font-mono text-[11px] font-semibold text-[#030405]">
              p50 {status?.lag_p50_ms ?? 0}ms
            </span>
          </div>
        </div>
      </button>
    </div>
  );
}
