export type DebeziumOp = "c" | "u" | "d" | "r";

export interface OrderRecord {
  order_id: string;
  customer: string;
  status: string;
  amount_cents: number;
}

export interface DebeziumSource {
  connector: string;
  db: string;
  schema: string;
  table: string;
  lsn: number;
  txId: number;
  ts_ms: number;
}

export interface CdcEvent {
  op: DebeziumOp;
  before: OrderRecord | null;
  after: OrderRecord | null;
  source: DebeziumSource;
  ts_ms: number;
  partition?: number;
  idempotency_key?: string;
  lag_ms?: number;
}

export interface PipelineStatus {
  source_rows: number;
  replica_rows: number;
  processed_count: number;
  deduplicated_count: number;
  dlt_count: number;
  active_ws_clients: number;
  ws_backpressure_drops: number;
  partition_counts: Record<string, number>;
  lag_p50_ms: number;
  lag_p95_ms: number;
  lag_p99_ms: number;
}

export interface ConsistencyReport {
  source_rows: number;
  replica_rows: number;
  missing_in_replica: number;
  extra_in_replica: number;
  hash_mismatches: number;
  consistent: boolean;
}

export interface DltRecord {
  partition: number;
  offset: number;
  key: string;
  ts_ms: number;
  error: string;
  raw_bytes: number;
}
