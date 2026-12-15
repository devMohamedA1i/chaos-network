"""CLI for dist-chaos-network."""

from __future__ import annotations

import argparse
import json

from . import __version__
from .core import ChaosNetwork


def build_parser():
    p = argparse.ArgumentParser(
        prog="dist-chaos-network",
        description="Replay deterministic network faults over a message bus.",
    )
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--messages", type=int, default=20)
    p.add_argument("--loss-rate", type=float, default=0.2)
    p.add_argument("--duplicate-rate", type=float, default=0.1)
    p.add_argument("--max-delay-ticks", type=int, default=3)
    p.add_argument("--json", action="store_true")
    p.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    return p


def main(argv=None):
    args = build_parser().parse_args(argv)
    bus = ChaosNetwork(
        seed=args.seed,
        loss_rate=args.loss_rate,
        duplicate_rate=args.duplicate_rate,
        max_delay_ticks=args.max_delay_ticks,
    )
    for i in range(args.messages):
        bus.send("client", "server", "jobs", {"n": i})
    delivered = bus.drain()
    result = {
        "stats": bus.stats,
        "delivered": len(delivered),
        "order": [m["payload"]["n"] for m in delivered],
    }
    print(
        json.dumps(result, indent=2)
        if args.json
        else f"stats={bus.stats} delivered={len(delivered)}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
