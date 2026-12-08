
from threading import Lock, Event
from collections import deque
from app.schema import NoQuorumError
import logging
import random
import time
import threading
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
        if heartbeat_interval is not None:
            for s in secondaries:
                threading.Thread(target=self.heartbeat_loop, args=(s,), daemon=True).start()
        for s in secondaries:
            threading.Thread(target=self.replication_worker, args=(s,), daemon=True).start()

    def append_message(self, message: str, w: int):
        if not self.quorum():
            raise NoQuorumError("No quorum: master is in read-only mode, system cannot guarantee replication")

        if w <= 0 or w > len(self.secondaries) + 1:
            raise ValueError(f"Write concern must be between 1 and {len(self.secondaries) + 1}")
        required_secondary_acks = w - 1

        with self.replication_progress:
            self.sequence += 1
            sequence = self.sequence
            self.messages.append({"sequence": sequence, "message": message})
            logger.info("Received message: %s, seq_N=%s, write_concern=%s", message, sequence, w)

            # new message: wake up the couriers
            self.replication_progress.notify_all()

            if required_secondary_acks == 0:
                logger.info(
                    "Write concern satisfied for seq_N=%s: no Secondary ACK required, return response to Client",
                    sequence)
                return

            self.replication_progress.wait_for(
                lambda: sum(1 for s in self.secondaries
                            if self.secondary_last_sequence[s] >= sequence) >= required_secondary_acks)

        logger.info("Write concern satisfied for seq_N=%s, message=%s", sequence, message)


    def replication_worker(self, secondary):
        attempt = 0
        while True:
            with self.replication_progress:
                self.replication_progress.wait_for(
                    lambda: self.sequence > self.secondary_last_sequence[secondary])
                start = self.secondary_last_sequence[secondary]
                batch = [(item["sequence"], item["message"])
                         for item in self.messages[start:start + BATCH_SIZE]]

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
