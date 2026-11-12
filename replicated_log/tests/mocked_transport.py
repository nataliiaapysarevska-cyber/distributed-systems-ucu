import time
from threading import Event, Lock, Timer
import logging

logger = logging.getLogger(__name__)


class MockedTransport:

    def __init__(self, timeout=None):
        self.delays = {}
        self.reorder_messages = {}
        self.buffer = {}
        self.reorder_events = {}
        self.lock = Lock()
        self.timeout = timeout
        self.drop_messages = {}

    def set_delay(self, master, secondary, delay_seconds):
        self.delays[(master, secondary)] = delay_seconds

    def remove_delay(self, master, secondary):
        self.delays.pop((master, secondary), None)

    def set_reorder(self, master, secondary, messages_cnt):
        self.reorder_messages[(master, secondary)] = messages_cnt
        self.reorder_events[(master, secondary)] = Event()

    def remove_reorder(self, master, secondary):
        self.reorder_messages.pop((master, secondary), None)

    def set_drop(self, master, secondary):
        self.drop_messages[(master, secondary)] = True

    def remove_drop(self, master, secondary):
        self.drop_messages.pop((master, secondary), None)

    def send(self, master, secondary, message, sequence):
        key = (master, secondary)

        if key in self.drop_messages:
            raise ConnectionError("Message dropped")

        delay = self.delays.get(key, 0)

        if self.timeout is not None and delay > self.timeout:
            Timer(delay, secondary.append_message, args=(message, sequence)).start()
            time.sleep(self.timeout)
            raise TimeoutError(f"no response from secondary within {self.timeout}s")
        if delay > 0:
            time.sleep(delay)

        has_reorder = False
        is_last_message = False
        messages_to_send = []

        with self.lock:
            reorder_messages_cnt = self.reorder_messages.get(key, 0)

            if reorder_messages_cnt > 0:
                has_reorder = True

                self.buffer.setdefault(key, [])
                self.buffer[key].append((message, sequence))

                if len(self.buffer[key]) == reorder_messages_cnt:
                    is_last_message = True

                    messages_to_send = sorted(self.buffer[key], key=lambda item: item[1], reverse=True)
                    self.buffer[key].clear()
                    self.remove_reorder(master, secondary)

        if not has_reorder:
            return secondary.append_message(message, sequence)

        event = self.reorder_events[key]

        if is_last_message:
            for buffered_message, buffered_sequence in messages_to_send:
                secondary.append_message(
                    buffered_message,
                    buffered_sequence
                )

                logger.info("Reordering: sending message '%s' with seq_N=%s", buffered_message, buffered_sequence)

            event.set()

        else:
            if not event.wait(timeout=10):
                raise TimeoutError(
                    f"Reorder buffer was not filled for seq={sequence}"
                )

        return secondary.last_sequence

    def send_batch(self, master, secondary, messages):
        key = (master, secondary)
        if key in self.drop_messages:
            raise ConnectionError("Batch dropped")
        return secondary.append_batch(messages)

    def ping(self, master, secondary):
        key = (master, secondary)
        if key in self.drop_messages:
            raise ConnectionError("Ping dropped")
        return secondary.get_last_sequence()