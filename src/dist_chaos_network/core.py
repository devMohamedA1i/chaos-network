"""Deterministic fault-injecting message bus (loss, delay, reorder, partition)."""

from __future__ import annotations

import hashlib
import heapq
import itertools
import random


class ChaosNetwork:
    def __init__(self, seed=42, loss_rate=0.1, duplicate_rate=0.0, max_delay_ticks=3):
        if not 0 <= loss_rate <= 1 or not 0 <= duplicate_rate <= 1:
            raise ValueError("rates must be between 0 and 1")
        self.rng = random.Random(seed)
        self.loss_rate = float(loss_rate)
        self.duplicate_rate = float(duplicate_rate)
        self.max_delay_ticks = int(max_delay_ticks)
        self.now = 0
        self._counter = itertools.count()
        self._pending = []
        self.partition_groups = None
        self.stats = {
            "sent": 0,
            "delivered": 0,
            "dropped_loss": 0,
            "dropped_partition": 0,
            "duplicated": 0,
        }

    def partition(self, groups):
        self.partition_groups = [list(g) for g in groups]

    def heal(self):
        self.partition_groups = None

    def _same_side(self, source, dest):
        if self.partition_groups is None:
            return True
        group_of = {}
        for idx, group in enumerate(self.partition_groups):
            for member in group:
                group_of[member] = idx
        return group_of.get(source) == group_of.get(dest)

    def send(self, source, dest, topic, payload):
        self.stats["sent"] += 1
        message_id = hashlib.sha256(
            f"{next(self._counter)}:{source}:{dest}:{topic}".encode()
        ).hexdigest()[:12]
        message = {
            "id": message_id,
            "source": source,
            "dest": dest,
            "topic": topic,
            "payload": payload,
            "sent_at": self.now,
        }
        if not self._same_side(source, dest):
            self.stats["dropped_partition"] += 1
            return message
        if self.rng.random() < self.loss_rate:
            self.stats["dropped_loss"] += 1
            return message
        delay = self.rng.randint(0, self.max_delay_ticks) if self.max_delay_ticks else 0
        heapq.heappush(self._pending, (self.now + delay, next(self._counter), message))
        if self.rng.random() < self.duplicate_rate:
            self.stats["duplicated"] += 1
            heapq.heappush(self._pending, (self.now + delay + 1, next(self._counter), message))
        return message

    def tick(self, steps=1):
        delivered = []
        for _ in range(steps):
            self.now += 1
            while self._pending and self._pending[0][0] <= self.now:
                _when, _seq, message = heapq.heappop(self._pending)
                delivered.append({**message, "delivered_at": self.now})
                self.stats["delivered"] += 1
        return delivered

    def drain(self, max_ticks=100):
        delivered = []
        for _ in range(max_ticks):
            if not self._pending:
                break
            delivered.extend(self.tick())
        return delivered

    def pending_count(self):
        return len(self._pending)
