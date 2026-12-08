import time
from threading import Lock, Timer
import logging

logger = logging.getLogger(__name__)


class MockedTransport:

    def __init__(self, timeout=None):
        self.delays = {}
        self.reorder_messages = {}
        self.lock = Lock()
        self.timeout = timeout
        self.drop_messages = {}

    def set_delay(self, master, secondary, delay_seconds):
        self.delays[(master, secondary)] = delay_seconds

    def remove_delay(self, master, secondary):
        self.delays.pop((master, secondary), None)

    def set_reorder(self, master, secondary, messages_cnt):
        self.reorder_messages[(master, secondary)] = messages_cnt

    def remove_reorder(self, master, secondary):
        self.reorder_messages.pop((master, secondary), None)

    def set_drop(self, master, secondary):
        self.drop_messages[(master, secondary)] = True

    def remove_drop(self, master, secondary):
        self.drop_messages.pop((master, secondary), None)

    def send_batch(self, master, secondary, messages):
        key = (master, secondary)
        if key in self.drop_messages:
            raise ConnectionError("Batch dropped")

        delay = self.delays.get(key, 0)

        if self.timeout is not None and delay > self.timeout:
            Timer(delay, secondary.append_batch, args=(messages,)).start()
            time.sleep(self.timeout)
            raise TimeoutError(f"no response from secondary within {self.timeout}s")
        if delay > 0:
            time.sleep(delay)

        with self.lock:
            reorder = self.reorder_messages.get(key, 0) > 0
            if reorder:
                self.remove_reorder(master, secondary)
        if reorder:
            messages = list(reversed(messages))
            logger.info("Reordering: delivering batch in order %s", [seq for seq, _ in messages])
        return secondary.append_batch(messages)


    def ping(self, master, secondary):
        key = (master, secondary)
        if key in self.drop_messages:
            raise ConnectionError("Ping dropped")
        return secondary.get_last_sequence()