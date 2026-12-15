# dist-chaos-network

Deterministic fault-injecting message bus simulating packet loss, duplication, reordering delays, and network partitions. A Python package for distributed systems, queues, and resilience that runs locally, with a test suite designed to pass completely offline.

## Problem

Resilience code needs reproducible chaos. This bus seeds all randomness, schedules deliveries by tick with jitter, and reports sent/delivered/dropped/duplicated counts for exact assertions.

## Quickstart

1. Install:

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
```

2. Replay 20 messages at 20% loss:

```bash
dist-chaos-network --messages 20 --loss-rate 0.2 --json
```

3. Different seed, different faults:

```bash
dist-chaos-network --seed 7 --duplicate-rate 0.3 --max-delay-ticks 5
```

## Architecture

Sends draw loss, delay (0..max ticks), and duplication from one seeded RNG, so a scenario replays identically. `partition([[a],[b]])` drops cross-group sends immediately; `tick()` advances time and releases due messages in schedule order.

## Usage

```python
from dist_chaos_network import ChaosNetwork

bus = ChaosNetwork(seed=42, loss_rate=0.1)
bus.send("a", "b", "jobs", {"n": 1})
print(bus.drain())
```

CLI flags: `--seed`, `--messages`, `--loss-rate`, `--duplicate-rate`, `--max-delay-ticks`, and `--json`.

## License

Apache-2.0. See [LICENSE](LICENSE).
