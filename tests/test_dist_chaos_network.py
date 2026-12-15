from dist_chaos_network import ChaosNetwork
from dist_chaos_network.cli import main


def test_lossless_delivery():
    bus = ChaosNetwork(seed=1, loss_rate=0.0, duplicate_rate=0.0, max_delay_ticks=0)
    for i in range(3):
        bus.send("a", "b", "t", i)
    delivered = bus.drain()
    assert [m["payload"] for m in delivered] == [0, 1, 2]
    assert bus.stats["delivered"] == 3


def test_partition_drops_cross_traffic():
    bus = ChaosNetwork(seed=1, loss_rate=0.0)
    bus.partition([["a"], ["b"]])
    bus.send("a", "b", "t", "x")
    bus.send("a", "a", "t", "local")
    delivered = bus.drain()
    assert [m["payload"] for m in delivered] == ["local"]
    assert bus.stats["dropped_partition"] == 1


def test_deterministic_replay():
    def run():
        bus = ChaosNetwork(seed=9, loss_rate=0.3, duplicate_rate=0.2)
        for i in range(10):
            bus.send("a", "b", "t", i)
        return [(m["payload"], m["delivered_at"]) for m in bus.drain()], bus.stats

    assert run() == run()


def test_cli(capsys):
    assert main(["--messages", "5", "--json"]) == 0
    assert '"stats"' in capsys.readouterr().out
