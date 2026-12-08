import httpx
import logging
import os

logger = logging.getLogger(__name__)
TIMEOUT = float(os.getenv("HTTP_TIMEOUT", "15"))
class HttpTransport:

    def send_batch(self, master, secondary_url, messages):
        response = httpx.post(
            f"{secondary_url}/replicate_batch",
            json={"messages": [{"message": message, "sequence": sequence}
                               for sequence, message in messages]},
            timeout=TIMEOUT
        )

        response.raise_for_status()
        logger.info("Batch ACK from %s for seq_N=%s..%s", secondary_url, messages[0][0], messages[-1][0])

        return response.json().get("last_sequence")

    def ping(self, master, secondary_url):
        response = httpx.get(
            f"{secondary_url}/health",
            timeout=1
        )

        response.raise_for_status()
        last_sequence = response.json().get("last_sequence")
        return last_sequence