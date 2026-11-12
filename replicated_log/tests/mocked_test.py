import time
from concurrent.futures import ThreadPoolExecutor

from app.master_node import MasterNode
from app.secondary_node import SecondaryNode
from tests.mocked_transport import MockedTransport
from app.phi_failure_detector import HEALTHY, UNHEALTHY

def wait_until(condition, timeout=5, interval=0.1):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if condition():
            return True
        time.sleep(interval)
    return False


def restart(node):
    with node.lock:
        node.messages.clear()
        node.last_sequence = 0


def print_state(master, secondary1, secondary2):
    print("  Master:     ", master.list_messages())
    print("  Secondary1: ", secondary1.list_messages())
    print("  Secondary2: ", secondary2.list_messages())


# ======================================================================
print("\n==================== Iteration 1: Synchronous replication ====================")
# ======================================================================

print("\n-------- Iteration 1: Blocking replication --------")
transport = MockedTransport()

secondary1 = SecondaryNode(transport)
secondary2 = SecondaryNode(transport)

master = MasterNode(
    transport=transport,
    secondaries=[secondary1, secondary2]
)


# m1: delay for the first secondary for 5 sec
transport.set_delay(master, secondary1, 5)

start = time.perf_counter()
master.append_message("m1", 3)
elapsed = time.perf_counter() - start

assert master.list_messages() == ["m1"]
assert secondary1.list_messages() == ["m1"]
assert secondary2.list_messages() == ["m1"]
assert 5 <= elapsed < 6


# m2: delay for the second secondary for 6 sec
transport.set_delay(master, secondary2, 6)

start = time.perf_counter()
master.append_message("m2", 3)
elapsed = time.perf_counter() - start

assert master.list_messages() == ["m1", "m2"]
assert secondary1.list_messages() == ["m1", "m2"]
assert secondary2.list_messages() == ["m1", "m2"]

assert 6 <= elapsed < 7


# m3: remove all delays and check
transport.remove_delay(master, secondary1)
transport.remove_delay(master, secondary2)

start = time.perf_counter()
master.append_message("m3", 3)
elapsed = time.perf_counter() - start

assert master.list_messages() == ["m1", "m2", "m3"]
assert secondary1.list_messages() == ["m1", "m2", "m3"]
assert secondary2.list_messages() == ["m1", "m2", "m3"]

assert elapsed < 1
print(f"  m3 took {elapsed:.2f}s (expected no blocking)")
print_state(master, secondary1, secondary2)
print("Blocking replication test passed")


# ======================================================================
print("\n==================== Iteration 2: Semi-synchronous replication ====================")
# ======================================================================

print("\n-------- Iteration 2: Reordering --------")
transport = MockedTransport()
secondary1 = SecondaryNode(transport)
secondary2 = SecondaryNode(transport)
master = MasterNode(transport=transport, secondaries=[secondary1, secondary2])

# Secondary1 waits for 2 messages and receives them in reverse order
transport.set_reorder(master, secondary1, 2)
start = time.perf_counter()

with ThreadPoolExecutor(max_workers=4) as executor:
    m1_future = executor.submit(master.append_message, "m1", 3)
    m2_future = executor.submit(master.append_message, "m2", 3)
    m1_future.result()
    m2_future.result()

elapsed = time.perf_counter() - start

assert master.list_messages() == ["m1", "m2"]
assert secondary1.list_messages() == ["m1", "m2"]
assert secondary2.list_messages() == ["m1", "m2"]
print(f"  Replicated in {elapsed:.2f}s")
print_state(master, secondary1, secondary2)
print("Reordering test passed")


print("\n-------- Iteration 2: Eventual consistency --------")
transport = MockedTransport()
secondary1 = SecondaryNode(transport)
secondary2 = SecondaryNode(transport)
master = MasterNode(transport=transport, secondaries=[secondary1, secondary2])

transport.set_delay(master, secondary2, 5)
master.append_message("m1", 1)

assert master.list_messages() == ["m1"]
assert secondary2.list_messages() == []
print("  Temporary inconsistency:")
print_state(master, secondary1, secondary2)

print("  Waiting 5.5s...")
time.sleep(5.5)

assert secondary2.list_messages() == ["m1"]
print("  Eventually consistent:")
print_state(master, secondary1, secondary2)
print("Eventual consistency test passed")


# ======================================================================
print("\n==================== Iteration 3: Retry, deduplication, total order ====================")
# ======================================================================

print("\n-------- Iteration 3: Retry --------")
transport = MockedTransport(timeout=2)
secondary1 = SecondaryNode(transport)
secondary2 = SecondaryNode(transport)
master = MasterNode(transport=transport, secondaries=[secondary1, secondary2], max_delay=2)

transport.set_drop(master, secondary1)
master.append_message("m1", 1)
time.sleep(10)
transport.remove_drop(master, secondary1)

assert wait_until(lambda: secondary1.list_messages() == ["m1"])
print_state(master, secondary1, secondary2)
print("Retry test passed")


print("\n-------- Iteration 3: Retry + deduplication --------")
transport.set_delay(master, secondary2, 10)
master.append_message("m2", 1)
time.sleep(10)
transport.remove_delay(master, secondary2)
time.sleep(11)

assert secondary2.list_messages() == ["m1", "m2"], f"S2 has {secondary2.list_messages()}"
print_state(master, secondary1, secondary2)
print("Retry + deduplication test passed")


print("\n-------- Iteration 3: Total order --------")
transport = MockedTransport(timeout=2)
secondary1 = SecondaryNode(transport)
secondary2 = SecondaryNode(transport)
master = MasterNode(transport=transport, secondaries=[secondary1, secondary2], base_delay=2)

master.append_message("m1", 1)
master.append_message("m2", 1)
assert wait_until(lambda: secondary1.list_messages() == ["m1", "m2"]), f"S1 has {secondary1.list_messages()}"

transport.set_drop(master, secondary1)
master.append_message("m3", 1)
time.sleep(0.5)
transport.remove_drop(master, secondary1)
master.append_message("m4", 1)
time.sleep(0.5)

assert secondary1.list_messages() == ["m1", "m2"], f"S1 has {secondary1.list_messages()}"
print("m4 delivered but hidden until m3 arrives:")
print_state(master, secondary1, secondary2)

time.sleep(10)
assert wait_until(lambda: secondary1.list_messages() == ["m1", "m2", "m3", "m4"])
print("After retry interval:")
print_state(master, secondary1, secondary2)
print("Total order test passed")


print("\n-------- Iteration 3: Catch-up after restart --------")
transport = MockedTransport(timeout=2)
secondary1 = SecondaryNode(transport)
secondary2 = SecondaryNode(transport)
master = MasterNode(transport=transport, secondaries=[secondary1, secondary2], max_delay=2)

master.append_message("m1", 3)
master.append_message("m2", 3)
master.append_message("m3", 3)

restart(secondary2)
assert secondary2.list_messages() == [], f"S2 has {secondary2.list_messages()}"
print("After Secondary2 restart:")
print_state(master, secondary1, secondary2)

master.append_message("m4", 3)
assert secondary2.list_messages() == ["m1", "m2", "m3", "m4"], f"S2 has {secondary2.list_messages()}"
print("After m4 (catch-up):")
print_state(master, secondary1, secondary2)
print("Catch-up after restart test passed")

# ======================================================================
print("\n==================== Iteration 3: Heartbeats ====================")
# ======================================================================

print("\n-------- Heartbeats: health statuses --------")
transport = MockedTransport()
secondary1 = SecondaryNode(transport)
secondary2 = SecondaryNode(transport)
master = MasterNode(transport=transport,
                    secondaries=[secondary1, secondary2],
                    heartbeat_interval=0.2)

s1, s2 = str(secondary1), str(secondary2)
assert wait_until(lambda: master.health() == {s1: HEALTHY, s2: HEALTHY})
print("Both Healthy:", list(master.health().values()))

transport.set_drop(master, secondary2)
start = time.perf_counter()
assert wait_until(lambda: master.health()[s2] == UNHEALTHY)
print(f"S2 Unhealthy after {time.perf_counter() - start:.1f}s:", list(master.health().values()))
assert master.health()[s1] == HEALTHY

transport.remove_drop(master, secondary2)
assert wait_until(lambda: master.health()[s2] == HEALTHY)
print("S2 Healthy again:", list(master.health().values()))
print("Health statuses test passed")


print("\n-------- Heartbeats: retry wakes up on recovery --------")
transport = MockedTransport()
secondary1 = SecondaryNode(transport)
secondary2 = SecondaryNode(transport)
master = MasterNode(transport=transport,
                    secondaries=[secondary1, secondary2],
                    base_delay=16,
                    max_delay=16, heartbeat_interval=0.2)
s2 = str(secondary2)
assert wait_until(lambda: master.health()[s2] == HEALTHY)

transport.set_drop(master, secondary2)
msg_future = ThreadPoolExecutor(max_workers=1).submit(master.append_message, "m1", 3)
assert wait_until(lambda: master.health()[s2] == UNHEALTHY)

transport.remove_drop(master, secondary2)
start = time.perf_counter()
msg_future.result(timeout=30)
elapsed = time.perf_counter() - start
print(f"  m1 W=3 completed {elapsed:.1f}s after S2 came back (retry pause is 16s)")
assert elapsed < 3, f"retry was not woken up: {elapsed:.1f}s"
assert secondary2.list_messages() == ["m1"]
print("Retry wake-up test passed")

print("\n==================== All tests passed ====================")