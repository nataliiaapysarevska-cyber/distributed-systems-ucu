from fastapi import FastAPI
import time

from app.master_node import MasterNode
from app.transport import HttpTransport
from app.schema import Message, NoQuorumError
from app.log_config import setup_logging
import os
from fastapi import HTTPException

setup_logging()
app = FastAPI()

SECONDARIES = [
    s.strip()
    for s in os.getenv(
        "SECONDARIES",
        "http://127.0.0.1:8001,http://127.0.0.1:8002"
    ).split(",")
    if s.strip()
]
transport = HttpTransport()
master = MasterNode(
    transport=transport,
    secondaries=SECONDARIES,
    base_delay=float(os.getenv("RETRY_BASE_DELAY", "0.5")),
    max_delay=float(os.getenv("RETRY_MAX_DELAY", "16")),
    heartbeat_interval=float(os.getenv("HEARTBEAT_INTERVAL", "1")),
)


@app.post("/messages")
async def add_message(data: Message):
    t_start = time.perf_counter()
    try:
        await master.append_message_async(data.message, data.write_concern)
    except ValueError as e:
        raise HTTPException(
            status_code=400,
            detail=str(e)
        )
    except NoQuorumError as e:
        raise HTTPException(
            status_code=503,
            detail=str(e)
        )
    t_end = time.perf_counter()
    return {"status": "ok", "time to response (s)": round(t_end - t_start, 3)}


@app.get("/messages")
def get_messages():
    return master.list_messages()

@app.get("/health")
def get_health():
    return master.health()