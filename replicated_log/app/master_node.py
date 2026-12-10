
from threading import Lock, Event
from collections import deque
from app.schema import NoQuorumError
import logging
import random
import time
import threading
import asyncio
from app.phi_failure_detector import PhiAccrualDetector, HEALTHY, UNHEALTHY

logger = logging.getLogger(__name__)
BATCH_SIZE = 100


class MasterNode:
    def __init__(self, transport, secondaries, base_delay=0.5, max_delay=16, heartbeat_interval=None):
        self.transport = transport
        self.secondaries = secondaries
        self.messages = []
        self.sequence = 0
        self.lock = Lock()
        self.base_delay = base_delay
        self.max_delay = max_delay
        self.detector = PhiAccrualDetector(expected_interval=heartbeat_interval or 1.0)
        self.heartbeat_interval = heartbeat_interval
        self.heartbeats = {s: deque(maxlen=100) for s in secondaries}
        self.secondary_statuses = {s: None for s in secondaries}
        self.recovered_nodes = {s: Event() for s in secondaries}

        self.secondary_last_sequence = {s: 0 for s in secondaries}
        self.replication_progress = threading.Condition(self.lock)
        self.async_waiters = []
        if heartbeat_interval is not None:
            for s in secondaries:
                threading.Thread(target=self.heartbeat_loop, args=(s,), daemon=True).start()
        for s in secondaries:
            threading.Thread(target=self.replication_worker, args=(s,), daemon=True).start()

    def _append(self, message, w):
        if not self.quorum():
            raise NoQuorumError("No quorum: master is in read-only mode, system cannot guarantee replication")
        if w <= 0 or w > len(self.secondaries) + 1:
            raise ValueError(f"Write concern must be between 1 and {len(self.secondaries) + 1}")

        with self.replication_progress:
            self.sequence += 1
            sequence = self.sequence
            self.messages.append({"sequence": sequence, "message": message})
            logger.info("Received message: %s, seq_N=%s, write_concern=%s", message, sequence, w)
            self.replication_progress.notify_all()
        return sequence, w - 1

    def _acked_count(self, sequence):
        return sum(1 for s in self.secondaries if self.secondary_last_sequence[s] >= sequence)

    def append_message(self, message: str, w: int):
        sequence, required_secondary_acks = self._append(message, w)
        if required_secondary_acks == 0:
            return
        with self.replication_progress:
            self.replication_progress.wait_for(
                lambda: self._acked_count(sequence) >= required_secondary_acks)
        logger.info("Write concern satisfied for seq_N=%s, message=%s", sequence, message)

    async def append_message_async(self, message: str, w: int):
        sequence, required_secondary_acks = self._append(message, w)
        if required_secondary_acks == 0:
            return

        loop = asyncio.get_running_loop()
        future = loop.create_future()

        with self.lock:
            if self._acked_count(sequence) >= required_secondary_acks:
                return
            self.async_waiters.append((sequence, required_secondary_acks, loop, future))

        await future
        logger.info("Write concern satisfied for seq_N=%s, message=%s", sequence, message)

    def _wake_async_waiters(self):
        still_waiting = []
        for sequence, required, loop, future in self.async_waiters:
            if self._acked_count(sequence) >= required:
                loop.call_soon_threadsafe(self._set_done, future)
            else:
                still_waiting.append((sequence, required, loop, future))
        self.async_waiters = still_waiting

    @staticmethod
    def _set_done(future):
        if not future.done():
            future.set_result(True)

    def replication_worker(self, secondary):
        attempt = 0
        while True:
            with self.replication_progress:
                self.replication_progress.wait_for(
                    lambda: self.sequence > self.secondary_last_sequence[secondary])
                start = self.secondary_last_sequence[secondary]
                batch = [(item["sequence"], item["message"])
                         for item in self.messages[start:start + BATCH_SIZE]]

            with self.lock:
                status = self.secondary_statuses[secondary]
                recovered = self.recovered_nodes[secondary]
            if status == UNHEALTHY:
                logger.info("%s is Unhealthy, replication paused until it recovers", secondary)
                recovered.wait(timeout=self.max_delay)
                continue

            try:
                last_sequence = self.transport.send_batch(self, secondary, batch)
            except Exception as e:
                delay = min(self.max_delay, self.base_delay * 2 ** min(attempt, 10)) + random.uniform(0, 1)
                logger.warning("Batch %s..%s to %s failed (%s), retry #%s in %.1fs",
                               batch[0][0], batch[-1][0], secondary, e, attempt + 1, delay)
                self.recovered_nodes[secondary].wait(timeout=delay)
                attempt += 1
                continue

            attempt = 0
            with self.replication_progress:
                self.secondary_last_sequence[secondary] = last_sequence
                self.replication_progress.notify_all()
                self._wake_async_waiters()

    def heartbeat_loop(self, secondary):
        while True:
            try:
                last_sequence = self.transport.ping(self, secondary)
                with self.lock:
                    self.heartbeats[secondary].append(time.time())
                    if last_sequence is not None and last_sequence < self.secondary_last_sequence[secondary]:
                        logger.info("Heartbeat: %s has up to seq_N=%s, master expected %s, resetting cursor",
                                    secondary, last_sequence, self.secondary_last_sequence[secondary])
                        self.secondary_last_sequence[secondary] = last_sequence
                        self.replication_progress.notify_all()
            except Exception as e:
                logger.debug("Heartbeat to %s failed: %s", secondary, e)
            self.update_status(secondary)
            time.sleep(self.heartbeat_interval)

    def health(self):
        with self.lock:
            snapshot = {s: list(times) for s, times in self.heartbeats.items()}
        return {str(s): self.detector.status(times) for s, times in snapshot.items()}

    def update_status(self, secondary):
        with self.lock:
            times = list(self.heartbeats[secondary])
        new_status = self.detector.status(times)

        with self.lock:
            old_status = self.secondary_statuses[secondary]
            self.secondary_statuses[secondary] = new_status

        if new_status != old_status:
            logger.info("Secondary %s: %s -> %s", secondary, old_status, new_status)
            if new_status == HEALTHY and old_status is not None:
                with self.lock:
                    old_event = self.recovered_nodes[secondary]
                    self.recovered_nodes[secondary] = Event()
                old_event.set()

    def quorum(self):
        with self.lock:
            statuses = list(self.secondary_statuses.values())
        alive = 1 + sum(1 for st in statuses if st != UNHEALTHY)
        majority = (len(self.secondaries) + 1) // 2 + 1
        return alive >= majority

    def list_messages(self):
        with self.lock:
            return [item["message"] for item in self.messages]
