import os
import subprocess
import time

import httpx
from concurrent.futures import ThreadPoolExecutor

MASTER_URL = os.getenv("MASTER_URL", "http://127.0.0.1:8000")
SECONDARY_URL_1 = os.getenv("SECONDARY_URL_1", "http://127.0.0.1:8001")
SECONDARY_URL_2 = os.getenv("SECONDARY_URL_2", "http://127.0.0.1:8002")


def compose(*args, **env):
    # Run "docker compose <args>" from Python; extra env vars (e.g. S2_DELAY="5") go to compose
    subprocess.run(["docker", "compose", *args], check=True, env={**os.environ, **env})


def post_message(message, w, timeout=15):
    return httpx.post(
        f"{MASTER_URL}/messages",
        json={"message": message, "write_concern": w},
        timeout=timeout,
    )


def get_messages(node):
    try:
        return httpx.get(f"{node}/messages", timeout=5).json()
    except httpx.HTTPError:
        return "down"


def print_state():
    print(f"Master messages: {get_messages(MASTER_URL)}")
    print(f"Secondary1 messages: {get_messages(SECONDARY_URL_1)}")
    print(f"Secondary2 messages: {get_messages(SECONDARY_URL_2)}")


def wait_until(condition, timeout=30, interval=0.5):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if condition():
            return True
        time.sleep(interval)
    return False


print("------Setup: M + S1 + S2 (S2 delay 5s)------")
compose("down")
compose("up", "-d", "--build", S2_DELAY="5")  # all three nodes, S2 is slow
assert wait_until(lambda: all(get_messages(n) == [] for n in (MASTER_URL, SECONDARY_URL_1, SECONDARY_URL_2)))
print_state()

# ======================================================================
print("--------Iteration 2 Semi-Synchronous replication: Acceptance tests started--------")
# ======================================================================

print("------(Msg1, W=1)------")
start = time.perf_counter()
response1 = post_message("Msg1", 1)
elapsed = time.perf_counter() - start

print(f"Message 1 took {elapsed:.3f} seconds")
print_state()

assert response1.status_code == 200
assert get_messages(MASTER_URL) == ["Msg1"]

print("------(Msg2, W=2)------")
start = time.perf_counter()
response2 = post_message("Msg2", 2)
elapsed = time.perf_counter() - start

print(f"Message 2 took {elapsed:.3f} seconds")
print_state()

assert response2.status_code == 200
assert get_messages(MASTER_URL) == ["Msg1", "Msg2"]
assert get_messages(SECONDARY_URL_1) == ["Msg1", "Msg2"]

print("------(Msg3, W=3) & (Msg4, W=1)------")
start3 = time.perf_counter()
executor = ThreadPoolExecutor(max_workers=2)
print("------(Msg3, W=3) send------")
msg3_future = executor.submit(post_message, "Msg3", 3, )
time.sleep(0.1)
print("------(Msg4, W=1) send------")
start4 = time.perf_counter()
msg4_future = executor.submit(post_message, "Msg4", 1)
response4 = msg4_future.result()

elapsed4 = time.perf_counter() - start4
print(f"Message 4 took {elapsed4:.3f} seconds")
print_state()

assert response4.status_code == 200
assert elapsed4 < 1
assert get_messages(MASTER_URL) == ["Msg1", "Msg2", "Msg3", "Msg4"]

response3 = msg3_future.result()
elapsed3 = time.perf_counter() - start3
print(f"Message 3 took {elapsed3:.3f} seconds")
print_state()

assert response3.status_code == 200
assert elapsed3 >= 5
assert get_messages(MASTER_URL) == ["Msg1", "Msg2", "Msg3", "Msg4"]
assert get_messages(SECONDARY_URL_1) == ["Msg1", "Msg2", "Msg3", "Msg4"]
assert get_messages(SECONDARY_URL_2)[:3] == ["Msg1", "Msg2", "Msg3"]

print("------Eventual consistency (10s wait)------")
time.sleep(10)
print_state()

assert get_messages(MASTER_URL) == ["Msg1", "Msg2", "Msg3", "Msg4"]
assert get_messages(SECONDARY_URL_1) == ["Msg1", "Msg2", "Msg3", "Msg4"]
assert get_messages(SECONDARY_URL_2) == ["Msg1", "Msg2", "Msg3", "Msg4"]

print("--------Iteration 2 Semi-Synchronous replication: All tests passed--------")

# ======================================================================
print("--------Iteration 3 Semi-Synchronous replication with Retry Mechanism: Acceptance tests started--------")
# ======================================================================

print("------1. Start M + S1 (S2 is down)------")
compose("down")
compose("up", "-d", "master", "secondary1")
assert wait_until(lambda: get_messages(MASTER_URL) == [] and get_messages(SECONDARY_URL_1) == [])
print_state()

print("------2. (Msg1, W=1)------")
start = time.perf_counter()
response1 = post_message("Msg1", 1)
elapsed = time.perf_counter() - start

print(f"Message 1 took {elapsed:.3f} seconds")
print_state()

assert response1.status_code == 200
assert get_messages(MASTER_URL) == ["Msg1"]

print("------3. (Msg2, W=2)------")
start = time.perf_counter()
response2 = post_message("Msg2", 2)
elapsed = time.perf_counter() - start

print(f"Message 2 took {elapsed:.3f} seconds")
print_state()

assert response2.status_code == 200
assert get_messages(MASTER_URL) == ["Msg1", "Msg2"]
assert get_messages(SECONDARY_URL_1) == ["Msg1", "Msg2"]

print("------4. (Msg3, W=3) - should wait------")
executor = ThreadPoolExecutor(max_workers=2)
start3 = time.perf_counter()
msg3_future = executor.submit(post_message, "Msg3", 3, 120)  # long timeout: waits for S2
time.sleep(1)
assert not msg3_future.done(), "Msg3 W=3 must be blocked while S2 is down"
print("Msg3 is blocked")

print("------5. (Msg4, W=1) - should not be blocked by Msg3------")
start4 = time.perf_counter()
response4 = post_message("Msg4", 1)
elapsed4 = time.perf_counter() - start4

print(f"Message 4 took {elapsed4:.3f} seconds")
print_state()

assert response4.status_code == 200
assert elapsed4 < 1
assert get_messages(MASTER_URL) == ["Msg1", "Msg2", "Msg3", "Msg4"]

print("------6. Start S2------")
compose("up", "-d", "secondary2")
response3 = msg3_future.result(timeout=120)
elapsed3 = time.perf_counter() - start3

print(f"Message 3 took {elapsed3:.3f} seconds")
assert response3.status_code == 200

print("------7. Check messages on S2------")
assert wait_until(lambda: get_messages(SECONDARY_URL_2) == ["Msg1", "Msg2", "Msg3",
                                                            "Msg4"]), f"S2 has {get_messages(SECONDARY_URL_2)}"
print_state()

assert get_messages(MASTER_URL) == ["Msg1", "Msg2", "Msg3", "Msg4"]
assert get_messages(SECONDARY_URL_1) == ["Msg1", "Msg2", "Msg3", "Msg4"]

print("--------Iteration 3 Semi-Synchronous replication with Retry Mechanism: All tests passed--------")

# ======================================================================
print("--------Iteration 3 fix: web server is not blocked by waiting clients--------")
# ======================================================================

print("------1. Start M + S1 + S2, then stop S2------")
compose("down")
compose("up", "-d", "--build")
assert wait_until(lambda: all(get_messages(n) == [] for n in (MASTER_URL, SECONDARY_URL_1, SECONDARY_URL_2)))
compose("stop", "secondary2")
assert wait_until(
    lambda: httpx.get(f"{MASTER_URL}/health", timeout=5).json().get("http://secondary2:8000") == "Unhealthy")
print("S2 is Unhealthy")

clients = 80
print(f"------2. {clients} clients with W=3 - all of them wait for S2------")
http = httpx.Client(timeout=120, limits=httpx.Limits(max_connections=clients + 10))
executor = ThreadPoolExecutor(max_workers=clients)
w3_futures = [executor.submit(http.post, f"{MASTER_URL}/messages",
                              json={"message": f"w3-{i}", "write_concern": 3})
              for i in range(1, clients + 1)]
time.sleep(2)
assert not any(f.done() for f in w3_futures), "W=3 clients must wait while S2 is down"
print(f"{clients} clients are waiting")

print("------3. The server still answers other requests------")
start = time.perf_counter()
response = post_message("w2", 2)
elapsed = time.perf_counter() - start
print(f"W=2 message took {elapsed:.3f} seconds, server says: {response.json()}")
assert response.status_code == 200
assert elapsed < 1

start = time.perf_counter()
health = httpx.get(f"{MASTER_URL}/health", timeout=5).json()
elapsed = time.perf_counter() - start
print(f"GET /health took {elapsed:.3f} seconds: {health}")
assert elapsed < 1

print("------4. Start S2 - all waiting clients get an answer------")
compose("start", "secondary2")
start = time.perf_counter()
assert all(f.result(timeout=120).status_code == 200 for f in w3_futures)
print(f"All {clients} W=3 clients answered {time.perf_counter() - start:.2f}s after S2 started")

assert wait_until(lambda: get_messages(SECONDARY_URL_2) == get_messages(MASTER_URL))
assert len(get_messages(MASTER_URL)) == clients + 1
print(f"S2 has all {clients + 1} messages in the same order as the Master")

print("--------Iteration 3 fix: All tests passed--------")
