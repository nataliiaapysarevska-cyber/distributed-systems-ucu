import logging
from sortedcontainers import SortedDict
from threading import Lock

logger = logging.getLogger(__name__)


class SecondaryNode:
    def __init__(self, transport=None):
        self.messages = SortedDict()
        self.lock = Lock()
        self.last_sequence = 0

    def append_message(self, message: str, sequence: int):

        with self.lock:
            if sequence in self.messages:
                logger.info("Duplicate seq_N=%s ignored", sequence)
                return self.last_sequence
            self.messages[sequence] = message
            logger.info("Secondary stored message: %s, seq_N=%s", message, sequence)

            while self.last_sequence + 1 in self.messages:
                self.last_sequence += 1

            if sequence > self.last_sequence:
                logger.info("seq_N=%s buffered, waiting for seq_N=%s", sequence, self.last_sequence + 1)
            return self.last_sequence

    def append_batch(self, messages):
        for sequence, message in messages:
            self.append_message(message, sequence)
        with self.lock:
            return self.last_sequence

    def list_messages(self):
        with self.lock:
            return list(self.messages.values()[:self.last_sequence])

    def get_last_sequence(self):
        with self.lock:
            return self.last_sequence
