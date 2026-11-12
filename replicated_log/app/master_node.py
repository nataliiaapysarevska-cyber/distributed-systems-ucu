from concurrent.futures import ThreadPoolExecutor
from concurrent.futures import as_completed
from threading import Lock, Event
from collections import deque
from app.schema import NoQuorumError
import logging
import random
import time
import httpx
import threading
from app.phi_failure_detector import PhiAccrualDetector, HEALTHY, UNHEALTHY

logger = logging.getLogger(__name__)


class MasterNode:
    def __init__(self, transport, secondaries, base_delay=0.5, max_delay=16, heartbeat_interval=None):
        self.transport = transport
        self.secondaries = secondaries
        self.messages = []
        self.sequence = 0
        self.lock = Lock()
        self.executors = {s: ThreadPoolExecutor(max_workers=max(1, len(secondaries) * 5)) for s in self.secondaries}
        self.base_delay = base_delay
        self.max_delay = max_delay
        self.in_flight = {s: set() for s in self.secondaries}
        self.catching_up = {s: False for s in self.secondaries}
        self.detector = PhiAccrualDetector(expected_interval=heartbeat_interval or 1.0)
        self.heartbeat_interval = heartbeat_interval
        self.heartbeats = {s: deque(maxlen=100) for s in secondaries}
        self.secondary_statuses = {s: None for s in secondaries}
        self.recovered_nodes = {s: Event() for s in secondaries}
        if heartbeat_interval is not None:
            for s in secondaries:
                threading.Thread(target=self.heartbeat_loop, args=(s,), daemon=True).start()

    def append_message(self, message: str, w: int):
        if not self.quorum():
            raise NoQuorumError("No quorum: master is in read-only mode, system cannot guarantee replication")

        if w <= 0 or w > len(self.secondaries) + 1:
            raise ValueError(f"Write concern must be between 1 and {len(self.secondaries) + 1}")
        with self.lock:
            self.sequence += 1
            sequence = self.sequence
            logger.info("Received message: %s, seq_N=%s, write_concern=%s", message, sequence, w)
            self.messages.append({"sequence": sequence, "message": message})

        replicated_tasks = []
        required_secondary_acks = w - 1

        acks = 0
        for secondary_url in self.secondaries:
            replicated_task = self.executors[secondary_url].submit(
                self.send_with_retry,
                secondary_url,
                message,
                sequence
            )
            replicated_tasks.append(replicated_task)

        if required_secondary_acks == 0:
            logger.info("Write concern satisfied for seq_N=%s: no Secondary ACK required, return response to Client",
                        sequence)
            return

        for replicated_task in as_completed(replicated_tasks):
            try:
                replicated_task.result()
                acks += 1
                logger.info(
                    "ACK received for seq_N=%s: %s/%s required Secondary ACKs", sequence, acks, required_secondary_acks)
            except Exception as e:
                logger.error("Failed to ack message: %s", e)

            if acks == required_secondary_acks:
                break
        if acks < required_secondary_acks:
            raise RuntimeError(
                f"Write concern not satisfied: "
                f"required {required_secondary_acks} secondary ACKs, got {acks}"
            )

        logger.info("Write concern satisfied for seq_N=%s, message=%s", sequence, message)

    def with_retry(self, description, func, secondary):
        attempt = 0
        while True:
            try:
                return func()
            except Exception as e:
                if not self.is_retryable(e):
                    raise
                delay = min(self.max_delay, self.base_delay * 2 ** min(attempt, 10)) + random.uniform(0, 1)
                logger.warning("%s failed (%s), retry #%s in %.1fs", description, e, attempt + 1, delay)
                self.recovered_nodes[secondary].wait(timeout=delay)
                attempt += 1


    def send_with_retry(self, secondary, message, sequence):
        with self.lock:
            self.in_flight[secondary].add(sequence)
        try:
            last_sequence = self.with_retry(
                f"seq_N={sequence} to {secondary}",
                lambda: self.transport.send(self, secondary, message, sequence),
                secondary
            )
        finally:
            with self.lock:
                self.in_flight[secondary].discard(sequence)
        if last_sequence is not None and last_sequence < sequence:
            self.catch_up(secondary, last_sequence, sequence)
        return True

    def catch_up(self, secondary, last_sequence, sequence):
        with self.lock:
            missing = [(item["sequence"], item["message"])
                       for item in self.messages[last_sequence:sequence - 1]
                       if item["sequence"] not in self.in_flight[secondary]]
        if not missing:
            return
        logger.info("Catch-up %s: has up to seq_N=%s, sending batch %s..%s",
                    secondary, last_sequence, missing[0][0], missing[-1][0])
        self.with_retry(
            f"catch-up batch {missing[0][0]}..{missing[-1][0]} to {secondary}",
            lambda: self.transport.send_batch(self, secondary, missing),
            secondary
        )

    def heartbeat_loop(self, secondary):
        while True:
            try:
                last_sequence = self.transport.ping(self, secondary)
                with self.lock:
                    self.heartbeats[secondary].append(time.time())
                    current = self.sequence
                    flag_need_catch_up = last_sequence is not None and last_sequence < current and not self.catching_up[secondary]
                    if flag_need_catch_up:
                        self.catching_up[secondary] = True
                if flag_need_catch_up:
                    logger.info("Heartbeat: %s has up to seq_N=%s, master has %s", secondary, last_sequence, current)
                    self.executors[secondary].submit(self.heartbeat_catch_up, secondary, last_sequence, current)
            except Exception as e:
                logger.debug("Heartbeat to %s failed: %s", secondary, e)
            self.update_status(secondary)
            time.sleep(self.heartbeat_interval)

    def heartbeat_catch_up(self, secondary, last_sequence, current):
        try:
            self.catch_up(secondary, last_sequence, current + 1)
        finally:
            with self.lock:
                self.catching_up[secondary] = False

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

    @staticmethod
    def is_retryable(e):
        if isinstance(e, httpx.HTTPStatusError):
            return e.response.status_code >= 500
        return isinstance(e, (httpx.TransportError, ConnectionError, TimeoutError))

    def list_messages(self):
        with self.lock:
            return [item["message"] for item in self.messages]
