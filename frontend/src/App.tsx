import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { Pause, Play, Plus, Repeat, Search, ShieldCheck, Zap } from "lucide-react";
import type { CdcEvent, ConsistencyReport, DebeziumOp, DltRecord, OrderRecord, PipelineStatus } from "./types";
import { EventInspector } from "./components/EventInspector";
import { PipelineFlowStrip } from "./components/PipelineFlowStrip";
import { PartitionsView } from "./components/PartitionsView";
import { ConsistencyView } from "./components/ConsistencyView";
import { DltView } from "./components/DltView";

type NavTab = "stream" | "partitions" | "consistency" | "dlt";

const OP_STYLES: Record<DebeziumOp, { label: string; cls: string }> = {
  c: { label: "INSERT", cls: "bg-emerald-50 text-emerald-800 ring-1 ring-inset ring-emerald-200" },
  u: { label: "UPDATE", cls: "bg-neutral-100 text-neutral-800 ring-1 ring-inset ring-neutral-300" },
  d: { label: "DELETE", cls: "bg-rose-50 text-rose-700 ring-1 ring-inset ring-rose-200" },
  r: { label: "SNAPSHOT", cls: "bg-neutral-100 text-neutral-600 ring-1 ring-inset ring-neutral-200" },
};

function formatUsd(cents: number | undefined): string {
  if (cents === undefined) return "—";
  return `$${(cents / 100).toFixed(2)}`;
}

export default function App() {
  const [nav, setNav] = useState<NavTab>("stream");
  const [wsState, setWsState] = useState<"connecting" | "connected" | "disconnected">("connecting");
  const [paused, setPaused] = useState(false);
  const [queuedWhilePaused, setQueuedWhilePaused] = useState(0);
  const [pulseActive, setPulseActive] = useState(false);
  const [events, setEvents] = useState<CdcEvent[]>([]);
  const [selectedEvent, setSelectedEvent] = useState<CdcEvent | null>(null);
  const [status, setStatus] = useState<PipelineStatus | null>(null);
  const [consistency, setConsistency] = useState<ConsistencyReport | null>(null);
  const [dltRecords, setDltRecords] = useState<DltRecord[]>([]);
  const [orders, setOrders] = useState<OrderRecord[]>([]);

  const [opFilter, setOpFilter] = useState<"" | "c" | "u" | "d">("");
  const [search, setSearch] = useState("");
  const [busy, setBusy] = useState(false);
  const [verifying, setVerifying] = useState(false);
  const [toast, setToast] = useState<{ kind: "ok" | "err"; text: string } | null>(null);

  const [mutOp, setMutOp] = useState<"c" | "u" | "d">("c");
  const [mutOrderId, setMutOrderId] = useState(() => `ORD-${Math.floor(2000 + Math.random() * 7000)}`);
  const [mutCustomer, setMutCustomer] = useState("Northwind Logistics");
  const [mutStatus, setMutStatus] = useState("paid");
  const [mutAmount, setMutAmount] = useState("149.00");

  const pausedRef = useRef(paused);
  pausedRef.current = paused;
  const refreshTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  const toastTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  const pulseTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);

  const triggerPulse = useCallback(() => {
    setPulseActive(true);
    if (pulseTimerRef.current) clearTimeout(pulseTimerRef.current);
    pulseTimerRef.current = setTimeout(() => setPulseActive(false), 1800);
  }, []);

  const notify = useCallback((kind: "ok" | "err", text: string) => {
    if (toastTimerRef.current) clearTimeout(toastTimerRef.current);
    setToast({ kind, text });
    toastTimerRef.current = setTimeout(() => setToast(null), 3200);
  }, []);

  const refreshState = useCallback(async (forceEvents = false) => {
    try {
      const [sRes, eRes, dRes, oRes] = await Promise.all([
        fetch("/api/status"),
        fetch("/api/events?limit=150"),
        fetch("/api/dlt"),
        fetch("/api/orders"),
      ]);
      if (sRes.ok) setStatus(await sRes.json());
      if (eRes.ok && (forceEvents || !pausedRef.current)) {
        const data = await eRes.json();
        const nextEvents: CdcEvent[] = data.events ?? [];
        setEvents(nextEvents);
        setSelectedEvent((cur) => cur ?? (nextEvents.length > 0 ? nextEvents[0] : null));
      }
      if (dRes.ok) {
        const dData = await dRes.json();
        setDltRecords(dData.records ?? []);
      }
      if (oRes.ok) {
        const oData = await oRes.json();
        setOrders(oData.orders ?? []);
      }
    } catch {
      // ignore transient network errors
    }
  }, []);

  const scheduleRefresh = useCallback(() => {
    if (refreshTimerRef.current) clearTimeout(refreshTimerRef.current);
    refreshTimerRef.current = setTimeout(() => {
      refreshState(false);
    }, 220);
  }, [refreshState]);

  useEffect(() => {
    refreshState();
    let ws: WebSocket | null = null;
    let timer: ReturnType<typeof setTimeout> | null = null;
    let closed = false;
    let attempt = 0;

    const connect = () => {
      if (closed) return;
      setWsState("connecting");
      const proto = window.location.protocol === "https:" ? "wss" : "ws";
      ws = new WebSocket(`${proto}://${window.location.host}/ws/cdc?table=orders`);
      ws.onopen = () => {
        attempt = 0;
        setWsState("connected");
        scheduleRefresh();
      };
      ws.onmessage = (msg) => {
        try {
          const ev: CdcEvent = JSON.parse(msg.data);
          triggerPulse();
          if (!pausedRef.current) {
            setEvents((prev) => [ev, ...prev].slice(0, 300));
          } else {
            setQueuedWhilePaused((n) => n + 1);
          }
          scheduleRefresh();
        } catch {
          // ignore malformed ws message
        }
      };
      ws.onclose = () => {
        setWsState("disconnected");
        if (!closed) {
          const delay = Math.min(10000, 1000 * Math.pow(2, attempt));
          attempt += 1;
          timer = setTimeout(connect, delay);
        }
      };
    };

    connect();
    return () => {
      closed = true;
      if (timer) clearTimeout(timer);
      if (refreshTimerRef.current) clearTimeout(refreshTimerRef.current);
      if (pulseTimerRef.current) clearTimeout(pulseTimerRef.current);
      if (ws) ws.close();
    };
  }, [refreshState, scheduleRefresh, triggerPulse]);

  const filteredEvents = useMemo(() => {
    const q = search.trim().toLowerCase();
    return events.filter((ev) => {
      if (opFilter && ev.op !== opFilter) return false;
      if (!q) return true;
      const row = ev.after ?? ev.before;
      return (
        String(ev.source.lsn).includes(q) ||
        (row?.order_id ?? "").toLowerCase().includes(q) ||
        (row?.customer ?? "").toLowerCase().includes(q) ||
        (row?.status ?? "").toLowerCase().includes(q)
      );
    });
  }, [events, opFilter, search]);

  useEffect(() => {
    const onKeyDown = (e: KeyboardEvent) => {
      const tag = (e.target as HTMLElement | null)?.tagName;
      if (tag === "INPUT" || tag === "SELECT" || tag === "TEXTAREA") return;
      if (e.key === "Escape" && selectedEvent) {
        setSelectedEvent(null);
        return;
      }
      if (nav !== "stream" || filteredEvents.length === 0) return;
      if (e.key === "ArrowDown" || e.key === "ArrowUp") {
        e.preventDefault();
        const curIdx = selectedEvent
          ? filteredEvents.findIndex((ev) => ev.source.lsn === selectedEvent.source.lsn)
          : -1;
        const nextIdx =
          e.key === "ArrowDown"
            ? Math.min(filteredEvents.length - 1, curIdx + 1)
            : Math.max(0, curIdx <= 0 ? 0 : curIdx - 1);
        setSelectedEvent(filteredEvents[nextIdx]);
      }
    };
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, [filteredEvents, nav, selectedEvent]);

  const handleMutate = async (e: React.FormEvent) => {
    e.preventDefault();
    setBusy(true);
    try {
      const amountCents = Math.round(parseFloat(mutAmount || "0") * 100);
      const res = await fetch("/api/mutate", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          op: mutOp,
          order_id: mutOrderId.trim(),
          customer: mutCustomer.trim(),
          status: mutStatus,
          amount_cents: Number.isFinite(amountCents) ? amountCents : 1000,
        }),
      });
      const data = await res.json();
      if (!res.ok) {
        notify("err", data.error || "Mutation failed");
      } else {
        triggerPulse();
        notify("ok", `${OP_STYLES[mutOp].label} ${data.order_id} committed at LSN #${data.lsn}`);
        if (mutOp === "c") {
          setMutOrderId(`ORD-${Math.floor(2000 + Math.random() * 7999)}`);
        }
        await refreshState();
      }
    } finally {
      setBusy(false);
    }
  };

  const handleBurst = async () => {
    setBusy(true);
    try {
      const res = await fetch("/api/burst", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ count: 25, include_replay: true, include_malformed: true }),
      });
      const data = await res.json();
      triggerPulse();
      notify("ok", `Streamed ${data.burst_applied} events (+1 replay deduped, +1 DLT quarantined)`);
      await refreshState();
    } finally {
      setBusy(false);
    }
  };

  const handleReplayLast = async () => {
    setBusy(true);
    try {
      const res = await fetch("/api/replay-last", { method: "POST" });
      const data = await res.json();
      if (!res.ok) {
        notify("err", data.error || "Replay failed");
      } else {
        triggerPulse();
        notify("ok", `Replayed ${data.replayed_key} -> deduplicated by LSN watermark (total: ${data.deduplicated_total})`);
        await refreshState();
      }
    } finally {
      setBusy(false);
    }
  };

  const handleInjectMalformed = async () => {
    setBusy(true);
    try {
      const res = await fetch("/api/inject-malformed", { method: "POST" });
      const data = await res.json();
      notify("ok", `Malformed envelope quarantined to cdc.orders.dlt (total: ${data.dlt_total})`);
      await refreshState();
    } finally {
      setBusy(false);
    }
  };

  const handleVerify = async () => {
    setVerifying(true);
    try {
      const res = await fetch("/api/verify", { method: "POST" });
      const data: ConsistencyReport = await res.json();
      setConsistency(data);
      notify(
        data.consistent ? "ok" : "err",
        data.consistent
          ? `SHA-256 verified: ${data.replica_rows} rows 100% consistent`
          : `Drift detected: ${data.hash_mismatches} mismatches`
      );
    } finally {
      setVerifying(false);
    }
  };

  return (
    <div className="min-h-screen bg-[#f5f5f2] text-[#14161a]">
      {/* Calm Charcoal Header (#14161A) */}
      <header className="sticky top-0 z-40 border-b border-neutral-800 bg-[#14161a] text-white">
        <div className="mx-auto flex max-w-[1440px] flex-wrap items-center justify-between gap-4 px-6 py-3.5">
          <div className="flex items-center gap-6">
            <div className="flex items-center gap-2">
              <span className="font-display text-lg font-extrabold tracking-tight text-white">
                CDCSTREAM<span className="text-[#d9381e]">.</span>
              </span>
              <span className="ml-2 inline-flex items-center gap-1.5 rounded-full border border-neutral-800 bg-neutral-900 px-3 py-1 font-mono text-[11px] font-medium">
                <span
                  className={`h-2 w-2 rounded-full ${
                    wsState === "connected" ? "bg-emerald-400" : "bg-amber-400"
                  }`}
                />
                <span className="text-neutral-300">
                  {wsState === "connected" ? `LIVE · ${status?.active_ws_clients ?? 1} WS` : "RECONNECTING"}
                </span>
              </span>
            </div>

            <nav className="hidden items-center gap-1 md:flex">
              {(
                [
                  ["stream", "Live Stream"],
                  ["partitions", "Partitions"],
                  ["consistency", "SHA-256 Audit"],
                  ["dlt", `DLT (${status?.dlt_count ?? 0})`],
                ] as const
              ).map(([id, label]) => (
                <button
                  key={id}
                  type="button"
                  onClick={() => setNav(id)}
                  className={`rounded-full px-3.5 py-1.5 text-xs font-semibold transition-colors ${
                    nav === id ? "bg-white text-[#14161a]" : "text-neutral-400 hover:text-white"
                  }`}
                >
                  {label}
                </button>
              ))}
            </nav>
          </div>

          <div className="flex items-center gap-2">
            <button
              type="button"
              onClick={handleBurst}
              disabled={busy}
              className="inline-flex items-center gap-1.5 rounded-full bg-white px-4 py-1.5 text-xs font-bold text-[#14161a] transition-colors hover:bg-neutral-200 disabled:opacity-50"
            >
              <Zap className="h-3.5 w-3.5" />
              Burst 25
            </button>
            <button
              type="button"
              onClick={handleReplayLast}
              disabled={busy}
              className="inline-flex items-center gap-1.5 rounded-full border border-neutral-700 px-3.5 py-1.5 text-xs font-semibold text-neutral-200 transition-colors hover:border-neutral-400 hover:text-white disabled:opacity-50"
            >
              <Repeat className="h-3.5 w-3.5" />
              Replay
            </button>
            <button
              type="button"
              onClick={handleVerify}
              disabled={verifying}
              className="inline-flex items-center gap-1.5 rounded-full bg-[#d9381e] px-4 py-1.5 text-xs font-bold text-white transition-colors hover:bg-[#be2e17] disabled:opacity-50"
            >
              <ShieldCheck className="h-3.5 w-3.5" />
              {verifying ? "Auditing..." : "Verify SHA-256"}
            </button>
          </div>
        </div>
      </header>

      {/* Soft Warm-Neutral Canvas (#F5F5F2 — zero pure-white glare) */}
      <div className="mx-auto max-w-[1440px] space-y-5 px-6 py-5">
        <div className="flex flex-wrap items-end justify-between gap-4">
          <div>
            <h1 className="font-display text-2xl font-extrabold leading-tight text-[#14161a] md:text-3xl">
              Real-Time WAL Change Data Capture
            </h1>
            <p className="mt-1 text-xs text-neutral-500">
              PostgreSQL / SQLite WAL → Debezium JSON → 4-Partition Broker → Idempotent Replica &amp; WebSocket Fan-Out
            </p>
          </div>
          <a
            href="/metrics"
            target="_blank"
            rel="noreferrer"
            className="border-b border-neutral-400 pb-0.5 font-mono text-xs font-semibold text-neutral-700 transition-colors hover:border-[#14161a] hover:text-[#14161a]"
          >
            GET /metrics (Prometheus) →
          </a>
        </div>

        {/* 4 Ebanah Color-Blocked Status Cards */}
        <PipelineFlowStrip
          status={status}
          consistency={consistency}
          pulseActive={pulseActive}
          onNavigate={setNav}
        />

        {/* Workspace Area */}
        {nav === "stream" ? (
          <div className="grid grid-cols-1 gap-5 lg:grid-cols-[minmax(0,1fr)_370px]">
            {/* Left: Calm High-Contrast Stream Table */}
            <main className="flex min-w-0 flex-col overflow-hidden rounded-3xl border border-neutral-200/90 bg-white">
              {/* SQL Mutation Composer */}
              <form
                onSubmit={handleMutate}
                className="flex flex-wrap items-center gap-2 border-b-2 border-neutral-100 bg-neutral-50 px-5 py-3.5"
              >
                <select
                  aria-label="SQL Operation"
                  value={mutOp}
                  onChange={(e) => {
                    const nextOp = e.target.value as "c" | "u" | "d";
                    setMutOp(nextOp);
                    if (nextOp !== "c" && orders.length > 0) {
                      setMutOrderId(orders[0].order_id);
                    }
                  }}
                  className="h-9 rounded-full border-2 border-neutral-200 bg-white px-3.5 text-xs font-bold text-[#030405]"
                >
                  <option value="c">INSERT (c)</option>
                  <option value="u">UPDATE (u)</option>
                  <option value="d">DELETE (d)</option>
                </select>

                {mutOp === "c" ? (
                  <input
                    aria-label="Order ID"
                    value={mutOrderId}
                    onChange={(e) => setMutOrderId(e.target.value)}
                    placeholder="ORD-2001"
                    className="h-9 w-28 rounded-full border-2 border-neutral-200 bg-white px-3.5 font-mono text-xs font-semibold text-[#030405]"
                    required
                  />
                ) : (
                  <select
                    aria-label="Existing Order ID"
                    value={mutOrderId}
                    onChange={(e) => setMutOrderId(e.target.value)}
                    className="h-9 w-32 rounded-full border-2 border-neutral-200 bg-white px-3 font-mono text-xs font-semibold text-[#030405]"
                  >
                    {orders.map((o) => (
                      <option key={o.order_id} value={o.order_id}>
                        {o.order_id}
                      </option>
                    ))}
                  </select>
                )}

                {mutOp === "c" && (
                  <input
                    aria-label="Customer"
                    value={mutCustomer}
                    onChange={(e) => setMutCustomer(e.target.value)}
                    placeholder="Customer"
                    className="h-9 w-40 rounded-full border-2 border-neutral-200 bg-white px-3.5 text-xs text-[#030405]"
                  />
                )}

                {mutOp !== "d" && (
                  <>
                    <select
                      aria-label="Order Status"
                      value={mutStatus}
                      onChange={(e) => setMutStatus(e.target.value)}
                      className="h-9 rounded-full border-2 border-neutral-200 bg-white px-3 text-xs font-medium text-[#030405]"
                    >
                      <option value="created">created</option>
                      <option value="paid">paid</option>
                      <option value="packed">packed</option>
                      <option value="shipped">shipped</option>
                      <option value="delivered">delivered</option>
                    </select>
                    <input
                      aria-label="Amount USD"
                      type="number"
                      step="0.01"
                      min="0"
                      value={mutAmount}
                      onChange={(e) => setMutAmount(e.target.value)}
                      className="h-9 w-24 rounded-full border-2 border-neutral-200 bg-white px-3 font-mono text-xs tabular-nums text-[#030405]"
                    />
                  </>
                )}

                <button
                  type="submit"
                  disabled={busy || (mutOp !== "c" && orders.length === 0)}
                  className="inline-flex h-9 items-center gap-1.5 rounded-full bg-[#030405] px-4 text-xs font-bold text-white transition-colors hover:bg-[#f33615] disabled:opacity-50"
                >
                  <Plus className="h-3.5 w-3.5" />
                  Commit SQL
                </button>
              </form>

              {/* Filter Toolbar */}
              <div className="flex flex-wrap items-center justify-between gap-3 border-b border-neutral-200 px-5 py-3">
                <div className="flex flex-wrap items-center gap-2.5">
                  <div className="relative">
                    <Search className="pointer-events-none absolute top-2.5 left-3.5 h-3.5 w-3.5 text-neutral-400" />
                    <input
                      type="search"
                      value={search}
                      onChange={(e) => setSearch(e.target.value)}
                      placeholder="Filter order_id, customer, LSN..."
                      className="h-8.5 w-56 rounded-full border border-neutral-300 bg-white pr-3.5 pl-9 text-xs text-[#030405] placeholder:text-neutral-400"
                    />
                  </div>
                  <div className="flex gap-1">
                    {(["", "c", "u", "d"] as const).map((op) => (
                      <button
                        key={op || "all"}
                        type="button"
                        onClick={() => setOpFilter(op)}
                        className={`rounded-full px-3 py-1 text-xs font-bold transition-colors ${
                          opFilter === op
                            ? "bg-[#030405] text-white"
                            : "bg-neutral-100 text-neutral-600 hover:bg-neutral-200 hover:text-[#030405]"
                        }`}
                      >
                        {op === "" ? "All" : OP_STYLES[op].label}
                      </button>
                    ))}
                  </div>
                </div>

                <button
                  type="button"
                  onClick={() => {
                    setPaused((prev) => {
                      if (prev) {
                        setQueuedWhilePaused(0);
                        refreshState(true);
                      }
                      return !prev;
                    });
                  }}
                  className="inline-flex h-8.5 items-center gap-1.5 rounded-full border-2 border-neutral-200 px-3.5 text-xs font-bold text-[#030405] transition-colors hover:border-[#030405]"
                >
                  {paused ? <Play className="h-3.5 w-3.5 text-[#f33615]" /> : <Pause className="h-3.5 w-3.5" />}
                  {paused ? (queuedWhilePaused > 0 ? `Resume (${queuedWhilePaused})` : "Resume") : "Pause"}
                </button>
              </div>

              {/* Clean High-Contrast Table */}
              <div className="max-h-[500px] overflow-auto">
                {filteredEvents.length === 0 ? (
                  <div className="px-6 py-16 text-center">
                    <p className="font-display text-base font-bold text-[#030405]">No matching CDC events</p>
                    <p className="mt-1 text-xs text-neutral-500">
                      Commit a SQL mutation above or click <strong>Burst 25</strong> to stream real-time WAL events.
                    </p>
                  </div>
                ) : (
                  <table className="w-full border-collapse text-left text-xs">
                    <thead className="sticky top-0 z-10 border-b-2 border-neutral-200 bg-white font-mono text-[11px] uppercase tracking-wider text-neutral-400">
                      <tr>
                        <th className="px-5 py-3">LSN</th>
                        <th className="px-3 py-3">Op</th>
                        <th className="px-3 py-3">Part</th>
                        <th className="px-3 py-3">Order ID</th>
                        <th className="px-3 py-3">Customer</th>
                        <th className="px-3 py-3">Status</th>
                        <th className="px-3 py-3 text-right">Amount</th>
                        <th className="px-5 py-3 text-right">Lag</th>
                      </tr>
                    </thead>
                    <tbody className="divide-y divide-neutral-200">
                      {filteredEvents.map((ev) => {
                        const row = ev.after ?? ev.before;
                        const isSelected = selectedEvent?.source.lsn === ev.source.lsn;
                        const opMeta = OP_STYLES[ev.op];
                        return (
                          <tr
                            key={`${ev.source.lsn}-${ev.source.txId}`}
                            tabIndex={0}
                            aria-selected={isSelected}
                            onClick={() => setSelectedEvent(ev)}
                            onKeyDown={(e) => {
                              if (e.key === "Enter" || e.key === " ") {
                                e.preventDefault();
                                setSelectedEvent(ev);
                              }
                            }}
                            className={`group cursor-pointer transition-colors ${
                              isSelected ? "bg-[#f0f0ec]" : "hover:bg-neutral-50"
                            }`}
                          >
                            <td className="px-5 py-3 font-mono font-bold tabular-nums text-[#030405]">
                              #{ev.source.lsn}
                            </td>
                            <td className="px-3 py-3">
                              <span
                                className={`inline-flex rounded-full px-2.5 py-0.5 font-mono text-[10px] font-bold ${opMeta.cls}`}
                              >
                                {opMeta.label}
                              </span>
                            </td>
                            <td className="px-3 py-3 font-mono tabular-nums text-neutral-500">
                              P{ev.partition ?? 0}
                            </td>
                            <td className="px-3 py-3 font-mono font-bold text-[#030405] transition-colors group-hover:text-[#f33615]">
                              {row?.order_id ?? "—"}
                            </td>
                            <td className="max-w-[160px] truncate px-3 py-3 font-medium text-neutral-700">
                              {row?.customer ?? "—"}
                            </td>
                            <td className="px-3 py-3 font-mono text-neutral-600">{row?.status ?? "—"}</td>
                            <td className="px-3 py-3 text-right font-mono font-bold tabular-nums text-[#030405]">
                              {formatUsd(row?.amount_cents)}
                            </td>
                            <td className="px-5 py-3 text-right font-mono tabular-nums text-neutral-500">
                              {ev.lag_ms ?? 0} ms
                            </td>
                          </tr>
                        );
                      })}
                    </tbody>
                  </table>
                )}
              </div>
            </main>

            {/* Right: Obsidian Event Inspector */}
            <div className="min-h-[560px]">
              <EventInspector event={selectedEvent} onClose={() => setSelectedEvent(null)} />
            </div>
          </div>
        ) : (
          <div className="rounded-[1.75rem] border-2 border-neutral-200 bg-white">
            {nav === "partitions" ? (
              <PartitionsView status={status} />
            ) : nav === "consistency" ? (
              <ConsistencyView report={consistency} verifying={verifying} onVerify={handleVerify} />
            ) : (
              <DltView records={dltRecords} onInjectMalformed={handleInjectMalformed} busy={busy} />
            )}
          </div>
        )}
      </div>

      {/* Transient Calm Toast */}
      {toast && (
        <div
          role="status"
          aria-live="polite"
          className={`fixed right-6 bottom-6 z-50 rounded-full px-5 py-2.5 text-xs font-semibold shadow-lg ${
            toast.kind === "ok" ? "bg-[#14161a] text-white" : "bg-[#d9381e] text-white"
          }`}
        >
          {toast.text}
        </div>
      )}
    </div>
  );
}
