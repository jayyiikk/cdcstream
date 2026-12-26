from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from cdcstream.benchmarks.e2e_bench import run_e2e_benchmark


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="cdcstream",
        description="Real-time Change Data Capture (CDC) pipeline with Debezium, Kafka, and WebSocket fan-out.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    bench = sub.add_parser("benchmark", help="Run local 10,000-event WAL -> Broker -> Replica E2E benchmark")
    bench.add_argument("--events", type=int, default=10_000)
    bench.add_argument("--out-dir", type=Path, default=Path("data/bench"))
    bench.add_argument("--fig-dir", type=Path, default=Path("docs/figures"))

    serve = sub.add_parser("serve", help="Start CDC Control Plane and live WebSocket fan-out server")
    serve.add_argument("--host", default="127.0.0.1")
    serve.add_argument("--port", type=int, default=8050)
    serve.add_argument("--data-dir", type=Path, default=Path("data/runtime"))

    args = parser.parse_args(argv)

    if args.command == "benchmark":
        rep = run_e2e_benchmark(out_dir=args.out_dir, fig_dir=args.fig_dir, n_events=args.events)
        print(json.dumps(rep, indent=2))
        return 0

    if args.command == "serve":
        import uvicorn

        from cdcstream.api.app import create_app

        app = create_app(data_dir=args.data_dir)
        print(f"CDCStream Control Plane running at http://{args.host}:{args.port}")
        uvicorn.run(app, host=args.host, port=args.port)
        return 0

    return 1


if __name__ == "__main__":
    sys.exit(main())
