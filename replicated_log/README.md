# Iteration 1.
10 points

The Replicated Log should have the following deployment architecture: one Master and any number of Secondaries.

![img.png](img.png)

**_Master_** should expose a simple HTTP server (or alternative service with a similar API) with:
- _POST method_ - appends a message to the in-memory list
- _GET method_ - returns all messages from the in-memory list

**_Secondary_** should expose a simple HTTP server (or alternative service with a similar API) with:
- _GET method_ - returns all replicated messages from the in-memory list

Properties and assumptions:
- after each POST request, the message should be replicated on every Secondary server
- Master should ensure that Secondaries have received a message via ACK
- Master’s POST request should be finished only after receiving ACKs from all Secondaries (blocking replication approach)
- to test that the replication is blocking, introduce a delay/sleep on the Secondary
- at this stage, assume that the communication channel is a perfect link (no failures and messages lost)
- any RPC framework can be used for Master-Secondary communication (Sockets, language-specific RPC, HTTP, Rest, gRPC, …)
- your implementation should support logging
- Master and Secondaries should run in Docker

**Testing**

To test the system behaviour under different network failures in a predictable manner, it is proposed to additionally implement a test harness.

It should allow simulating network failures programmatically and verifying the expected behaviour through integration tests.

In the current iteration, it should be tested that replication runs in parallel and that the master waits for ACKs from all secondaries.

Possible Harness test can be represented in the following way:

```text
transport = MockedTransport()
masterNode = MasterNode(transport)
secondaryNode1 = SecondaryNode(transport)
secondaryNode2 = SecondaryNode(transport)

transport.setDelay(masterNode, secondaryNode1, 5 sec)

masterNode.appendMsg("m1") <- should be blocked for 5 sec
masterNode.listMsgs() -> "m1"

transport.setDelay(masterNode, secondaryNode2, 6 sec)

masterNode.appendMsg("m2") <- should be blocked for 6 sec
masterNode.listMsgs() -> "m1", "m2"

transport.removeDelay(masterNode, secondaryNode1)
transport.removeDelay(masterNode, secondaryNode2)

masterNode.appendMsg("m3") <- no blocking

masterNode.listMsgs() -> "m1", "m2", "m3"
secondaryNode1.listMsgs() -> "m1", "m2", "m3"
secondaryNode2.listMsgs() -> "m1", "m2", "m3"
```

---

# Iteration 2.
20 points

![img.png](img_1.png)

In the previous iteration, the replication was blocking for all secondaries, i.e. to return a response to the client, we should receive acknowledgements (ACK) from all secondaries.

Current iteration should provide tunable semi-synchronicity for replication, by defining write concern parameters.

- client POST request in addition to the message should also contain write concern parameter `w=1,2,3,...,n`
- `w` value specifies how many ACKs the master should receive before responding to the client:
  - `w = 1` - only from master
  - `w = 2` - from master and one secondary
  - `w = 3` - from master and two secondaries

Add logic for messages to guarantee the total ordering of messages.

**Testing**

- Using Test harness emulate replicas' inconsistency (and eventual consistency) with the master by introducing an artificial delay on the secondary node. In this case, the master and secondary should temporarily return different messages lists.

**Acceptance test:**

1. Start M + S1 + S2 (delay 5-10 sec)
2. send (Msg1, W=1) - Ok
3. send (Msg2, W=2) - Ok
4. send (Msg3, W=3) - Wait because of S2 replication delay
5. send (Msg4, W=1) - Ok - should not be blocked by step 4 (the command may run in a different thread)
6. Check messages on S2 - [Msg1, (Msg2), (Msg3)]
7. Check messages on M|S1 - [Msg1, Msg2, Msg3, Msg4]

Introducing new method into Test harness to emulate messages reordering:

```text
transport = MockedTransport()
masterNode = MasterNode(transport)
secondaryNode1 = SecondaryNode(transport)
secondaryNode2 = SecondaryNode(transport)

transport.reorderMessages(
    masterNode,
    secondaryNode1,
    messages_count=2
) <- should wait for N (2 by default) messages and reorder them

masterNode.appendMsg("m1")
masterNode.appendMsg("m2")

secondaryNode1.listMsgs() -> "m1", "m2"
<- messages should be listed in a correct order
```

---

# Iteration 3.
20 - 40 points
![img_2.png](img_2.png)
The current iteration should provide tunable semi-synchronicity for replication, with a retry mechanism that ensures all messages are delivered exactly once in total order.

Main features (maximum 20 points):

- If message delivery fails (due to connection, or internal server error, or the secondary being unavailable), the delivery attempts should be repeated - retry
  - If one of the secondaries is down and w=3, the client should be blocked until the node becomes available. Clients running in parallel shouldn’t be blocked by the blocked one.
  - If w > 1, the client should be blocked until the message is delivered to all secondaries required by the write concern level. Clients running in parallel shouldn’t be blocked by the blocked one.
  - All messages that secondaries have missed due to unavailability should be replicated after (re)joining the master
  - Retries can be implemented with an unlimited number of attempts but, possibly with some “smart” delay logic
  - You can specify a timeout for the master in case if there is no response from the secondary
- All messages should be present exactly once in the secondary log - deduplication
- The order of messages should be the same in all nodes - total order
  - If secondary has received messages [msg1, msg2, msg4], it shouldn’t display the message ‘msg4’ until the ‘msg3’ will be received

**Testing**

```text
transport = MockedTransport()
masterNode = MasterNode(transport)
secondaryNode1 = SecondaryNode(transport)
secondaryNode2 = SecondaryNode(transport)

// testing retry
transport.dropMessage(masterNode, secondaryNode1)
masterNode.appendMsg("m1", w = 1) <- "m1" should be sent several times via retry logic
sleep(10 sec)
transport.removeDrop(masterNode, secondaryNode1)
secondaryNode1.listMsgs() -> "m1"

// testing retry and deduplication
transport.setDelay(masterNode, secondaryNode2, 10 sec) // delay should be enough for several retries
masterNode.appendMsg("m2", w = 1) <- "m2" should be sent several times via retry logic
sleep(10 sec)
transport.removeDelay(masterNode, secondaryNode2)
secondaryNode2.listMsgs() -> "m1", "m2" // only-one "m2"

// a new test run, starting from "m1" - testing total order
// set the retry interval big enough to make several checks
masterNode.appendMsg("m1", w = 1)
masterNode.appendMsg("m2", w = 1)
transport.dropMessage(masterNode, secondaryNode1)
masterNode.appendMsg("m3", w = 1) <- "m3" should be re-sent via retry logic after the retry interval
transport.removeDrop(masterNode, secondaryNode1)
masterNode.appendMsg("m4", w = 1)
secondaryNode1.listMsgs() -> "m1", "m2" // without "m3", "m4"
// after retry interval (10 sec)
secondaryNode1.listMsgs() -> "m1", "m2", "m3", "m4"
```

**Self-check acceptance test:**

1. Start M + S1
2. send (Msg1, W=1) - Ok
3. send (Msg2, W=2) - Ok
4. send (Msg3, W=3) - Wait
5. send (Msg4, W=1) - Ok
6. Start S2
7. Check messages on S2 - [Msg1, Msg2, Msg3, Msg4]

Additional features:

- Heartbeats (+15 points): a heartbeat mechanism to check secondaries’ health (status): Healthy -> Suspected -> Unhealthy, with an API on the master: `GET /health`
- Quorum append (+5 points): if there is no quorum, the master should be switched into read-only mode and shouldn’t accept messages append requests

---

# Implementation

The implementation contains one Master and two Secondary nodes.

## Master

The Master:

- accepts new messages via `POST /messages`
- stores messages in memory
- assigns a monotonically increasing sequence number to every message
- replicates messages to all Secondary nodes in parallel (one replication worker per Secondary)
- uses `write_concern` to determine how many Secondary ACKs must be received before responding to the client
- allows multiple client requests to be processed concurrently

For the current configuration with two Secondaries:

- `write_concern=1` - does not wait for a Secondary ACK
- `write_concern=2` - waits for one Secondary ACK
- `write_concern=3` - waits for both Secondary ACKs

Replication is started for all Secondaries regardless of the selected write concern.

### Replication worker (Iteration 3, reworked after the review)

The first version started a separate task with its own retry loop for every message and every Secondary.
An unavailable Secondary could take all threads of the pool, and the same messages could be sent by several paths at once
(retry, catch-up after ACK, catch-up from heartbeat).

Now there is **one replication worker per Secondary** and one replication path.

The Master keeps a cursor for every Secondary - `secondary_last_sequence`: the Secondary has all messages up to this number.

The worker loop:

1. sleeps until the Master has messages that the Secondary does not have yet
2. sends them in one batch (up to 100 messages) via `POST /replicate_batch`
3. success - the cursor becomes `last_sequence` from the answer, waiting clients are notified
4. failure - waits and tries again

The worker also checks the Secondary status (heartbeats):

- `Unhealthy` - the worker does not send anything and sleeps until the Secondary becomes Healthy again
  (or `max_delay` passes); log: `http://secondary2:8000 is Unhealthy, replication paused until it recovers`
- `Healthy` / `Suspected` / no status yet - the worker sends as usual

So the Master does not waste requests on a node that is known to be down.

Result:

- one thread per Secondary, regardless of how many messages are pending
- a client with `w=3` waits until the unavailable Secondary comes back; clients with `w=1` / `w=2` are not blocked
- when the Secondary is healthy, a batch usually contains one message; after downtime it contains everything that was missed

### Waiting clients (async, reworked after the review)

Before, `POST /messages` was a normal `def` endpoint: FastAPI ran it in a thread pool,
and every client with `w=3` held one thread while it was waiting for ACKs.
Many waiting clients could take all threads, and the web server stopped answering other requests.

Now `POST /messages` is `async def` and does not hold a thread while it waits:

1. the message gets a sequence number (as before)
2. the client creates an `asyncio.Future` and is added to the list of waiting clients
3. `await future` - the event loop is free to serve other requests
4. after every ACK the replication worker checks the waiting clients; when one has enough ACKs,
   the worker wakes it with `loop.call_soon_threadsafe(...)` (the worker is a normal thread, not part of the event loop)

Before a client is added to the list, the ACK count is checked under the lock, so an ACK that came in between is not lost.

The sync `append_message` (waiting on a `threading.Condition`) is kept for the harness tests.

### Retry

- the number of attempts is unlimited - the worker never stops
- the pause between attempts grows exponentially (`base_delay * 2^attempt`), but is never longer than `max_delay` (plus jitter)
- a random jitter (0-1 s) is added to the pause
- when a Secondary becomes Healthy again (heartbeats), the worker is woken up immediately instead of waiting for the end of the pause

The sequence number is assigned once, when the message is received, so a Secondary can recognize duplicates.

Parameters (environment variables):

- `HTTP_TIMEOUT`: request timeout to a Secondary, s (default 15)
- `RETRY_BASE_DELAY`: first pause between attempts, s (default 0.5)
- `RETRY_MAX_DELAY`: maximum pause between attempts, s (default 16, in `docker-compose.yml` - 3)
- `HEARTBEAT_INTERVAL`: pause between heartbeats, s (default 1)

### Catch-up after (re)joining

There is no separate catch-up mechanism - the same worker does it.

If a Secondary was restarted and lost its log, it answers with a `last_sequence` lower than the cursor
(in the answer to a batch or to a heartbeat). The cursor moves back, and the worker resends everything that is missing.

### Heartbeats (additional feature)

The Master pings every Secondary (`GET /health`) once per `HEARTBEAT_INTERVAL` in a separate background thread per Secondary and stores the arrival times of the last 100 answers.

The status is calculated with a **phi accrual failure detector**:

![img_3.png](img_3.png)

1. intervals between consecutive heartbeats → mean `μ` and standard deviation `σ` (`σ` is at least 0.5 s)
2. `t` - time since the last heartbeat
3. `P_later(t) = 1 - F(t)` - probability that a normal interval is even longer than `t` (`F` - CDF of the normal distribution)
4. `φ = -log10(P_later(t))`

φ Status: 
-  φ < 1 - Healthy
- 1 ≤ φ < 8 - Suspected 
- φ ≥ 8 (or no heartbeats at all) - Unhealthy

8 is the default conviction threshold in Cassandra and Akka. With a 1s interval a Secondary becomes Suspected after 2s of silence and Unhealthy after 4s.

Heartbeats are also used to:

- wake up the replication worker when a Secondary becomes Healthy again
- detect a restarted Secondary without new messages: if `last_sequence` from `/health` is lower than the cursor,
  the cursor moves back and the worker resends the missing messages (heartbeat itself does not send messages)

`GET /health` on the Master returns the status of every Secondary:

```json
{"http://secondary1:8000": "Healthy", "http://secondary2:8000": "Unhealthy"}
```

Status changes are logged: `Secondary http://secondary2:8000: Healthy -> Suspected`.

### Quorum append (additional feature)

Before a new message gets a sequence number, the Master checks the quorum: the majority of all nodes (Master included) must be alive.
Healthy and Suspected Secondaries count as alive.

With 2 Secondaries: 
- one Secondary down - writes are accepted (2 of 3)
- both down - read-only mode (1 of 3).

In read-only mode `POST /messages` returns `503` with `No quorum: master is in read-only mode`; `GET /messages` still works.
The status is updated once per heartbeat, so read-only mode starts with a delay of up to one heartbeat interval.

## Secondary

The Secondary nodes:

- receive replicated messages together with their sequence numbers
- store messages in memory using `SortedDict`
- maintain the last contiguous sequence number
- hide messages that arrive after a gap
- return visible messages via `GET /messages`

For example, if a Secondary receives:

```text
seq=1
seq=3
```

`seq=3` is stored but is not returned to the client because `seq=2` is missing.

After `seq=2` arrives, the Secondary returns:

```text
seq=1
seq=2
seq=3
```

This preserves total message ordering even when replication messages arrive out of order.

### Deduplication (Iteration 3)

Messages are stored by their sequence number.
If a message with an already known sequence number arrives, it is ignored and logged as a duplicate.
The check and the write are done under one lock, so two copies arriving at the same time cannot both be stored.

Every response returns the current `last_sequence`, including responses to duplicates.

### API

- `POST /replicate_batch` - messages: `{"messages": [{"message": "m1", "sequence": 1}, ...]}`
- `GET /messages` - visible messages
- `GET /health` - `{"status": "ok", "last_sequence": N}`, used by heartbeats

Master-to-Secondary communication is implemented over HTTP.

## Run with Docker

### 1. Start the system

```
docker compose up --build
```

Services:

- Master: http://127.0.0.1:8000
- Secondary 1: http://127.0.0.1:8001
- Secondary 2: http://127.0.0.1:8002

The Master does not depend on the Secondaries at start-up: it can be started without them and keeps retrying until they become available.

### 2. Send messages

Example with `write_concern=1`:

```
curl -X POST "http://127.0.0.1:8000/messages" \
  -H "Content-Type: application/json" \
  -d '{"message":"m1","write_concern":1}'
```

Example with `write_concern=2`:

```
curl -X POST "http://127.0.0.1:8000/messages" \
  -H "Content-Type: application/json" \
  -d '{"message":"m2","write_concern":2}'
```

Example with `write_concern=3`:

```
curl -X POST "http://127.0.0.1:8000/messages" \
  -H "Content-Type: application/json" \
  -d '{"message":"m3","write_concern":3}'
```

### 3. Read messages

```
curl "http://127.0.0.1:8000/messages"
curl "http://127.0.0.1:8001/messages"
curl "http://127.0.0.1:8002/messages"
```

## Artificial Delay

Secondary delays can be configured using environment variables.

For example:

```
docker compose down
S1_DELAY=0 S2_DELAY=5 docker compose up --build -d
```

With this configuration, Secondary 2 waits 5 seconds before processing every replicated batch.

This can be used to observe temporary inconsistency between the Master and Secondary 2 and to verify different write concern levels.

Example with `write_concern=1`:

```
curl -X POST "http://127.0.0.1:8000/messages" \
  -H "Content-Type: application/json" \
  -d '{"message":"m1","write_concern":1}'
```
`{"status":"ok","time to response (s)":0.002}`


Example with `write_concern=2`:

```
curl -X POST "http://127.0.0.1:8000/messages" \
  -H "Content-Type: application/json" \
  -d '{"message":"m2","write_concern":2}'
```

`{"status":"ok","time to response (s)":0.017}`

Example with `write_concern=3`:

```
curl -X POST "http://127.0.0.1:8000/messages" \
  -H "Content-Type: application/json" \
  -d '{"message":"m3","write_concern":3}'
```

`{"status":"ok","time to response (s)":5.014}`

## Unavailable Secondary (manual check)

Secondary 2 is not started

```
docker compose down
docker compose up --build -d master secondary1      
```

Example with `write_concern=1`:

```
curl -X POST "http://127.0.0.1:8000/messages" \
  -H "Content-Type: application/json" \
  -d '{"message":"i3-m1","write_concern":1}'
```
`{"status":"ok","time to response (s)":0.001}`


Example with `write_concern=2`:

```
curl -X POST "http://127.0.0.1:8000/messages" \
  -H "Content-Type: application/json" \
  -d '{"message":"i3-m2","write_concern":2}'
```

`{"status":"ok","time to response (s)":0.015}`

Example with `write_concern=3`:

```
curl -X POST "http://127.0.0.1:8000/messages" \
  -H "Content-Type: application/json" \
  -d '{"message":"i3-m3","write_concern":3}'
```
`.......wait..... `

A message with `write_concern=3` now waits; messages with `write_concern=1|2` are answered immediately.
After starting Secondary 2, the waiting request is completed and Secondary 2 receives all messages:

In another terminal run 
```
docker compose up -d secondary2
curl "http://127.0.0.1:8002/messages"
```

```
[+] Running 1/1
 ✔ Container replicated_log-secondary2-1  Started    
```

Result of i3-m3 message (the time depends on how long Secondary 2 was down)
```
curl -X POST "http://127.0.0.1:8000/messages" \
  -H "Content-Type: application/json" \
  -d '{"message":"i3-m3","write_concern":3}'
{"status":"ok","time to response (s)":38.181}
```

Read messages

```
curl "http://127.0.0.1:8000/messages"
curl "http://127.0.0.1:8001/messages"
curl "http://127.0.0.1:8002/messages"
```
Result 
```
["i3-m1","i3-m2","i3-m3"]["i3-m1","i3-m2","i3-m3"]["i3-m1","i3-m2","i3-m3"]
```

## Catch-up after restart (manual check)

```
docker compose down
docker compose up --build -d

curl -X POST "http://127.0.0.1:8000/messages" -H "Content-Type: application/json" -d '{"message":"m1","write_concern":3}'
curl -X POST "http://127.0.0.1:8000/messages" -H "Content-Type: application/json" -d '{"message":"m2","write_concern":3}'
curl -X POST "http://127.0.0.1:8000/messages" -H "Content-Type: application/json" -d '{"message":"m3","write_concern":3}'

docker compose restart secondary2
sleep 2
curl "http://127.0.0.1:8002/messages"
docker compose logs master | grep -E "resetting cursor|Batch ACK from http://secondary2"
```

Secondary 2 lost its in-memory log, but gets all messages back without any new message:

```
["m1","m2","m3"]

master INFO app.master_node: Heartbeat: http://secondary2:8000 has up to seq_N=0, master expected 3, resetting cursor
master INFO app.transport: Batch ACK from http://secondary2:8000 for seq_N=1..3
```

## Heartbeats and quorum (manual check)

```
docker compose up --build -d
docker compose stop secondary2
docker compose logs -f master        
curl "http://127.0.0.1:8000/health"
```

Result 
```
master-1  | 2026-11-12 18:57:33,595 master INFO app.master_node: Secondary http://secondary2:8000: None -> Healthy
master-1  | 2026-11-12 18:57:33,595 master INFO app.master_node: Secondary http://secondary1:8000: None -> Healthy
master-1  | 2026-11-12 18:57:36,628 master INFO app.master_node: Secondary http://secondary2:8000: Healthy -> Suspected
master-1  | 2026-11-12 18:57:38,659 master INFO app.master_node: Secondary http://secondary2:8000: Suspected -> Unhealthy

{"http://secondary1:8000":"Healthy","http://secondary2:8000":"Suspected"}
{"http://secondary1:8000":"Healthy","http://secondary2:8000":"Unhealthy"}
```

Stop both Secondaries - the Master switches to read-only mode:

```
docker compose stop secondary1
curl -X POST "http://127.0.0.1:8000/messages" \
  -H "Content-Type: application/json" \
  -d '{"message":"m1","write_concern":1}'
```

Result
`{"detail":"No quorum: master is in read-only mode, system cannot guarantee replication"}`

After `docker compose start secondary1 secondary2` writes are accepted again, and the restarted Secondaries catch up.
```
curl -X POST "http://127.0.0.1:8000/messages" \
  -H "Content-Type: application/json" \
  -d '{"message":"m2","write_concern":1}'
```
Result
```
{"status":"ok","time to response (s)":0.001}
```

## Testing

### Mocked Test Harness

All harness tests (Iterations 1-3) are in `tests/mocked_test.py`.

All deliveries go through `send_batch`. The mocked transport supports:

- artificial replication delays
- a response timeout: if the delay is longer than the timeout, the Master gets a `TimeoutError`,
  but the batch is still delivered to the Secondary later (as with a slow network) - this produces duplicates
- reordered delivery: the batch is delivered in reverse order
- dropped messages (`set_drop` / `remove_drop`) - the batch does not reach the Secondary and the Master gets a `ConnectionError`

Run the mocked test harness in Docker:

`docker compose --profile test run --rm --build test`

or locally:

`python -m tests.mocked_test`

Expected result:
```text
==================== All tests passed ====================
```

The mocked tests verify:

- parallel replication
- waiting for the required number of ACKs
- `w=1` returning without waiting for Secondaries
- temporary inconsistency and eventual consistency
- correct visible order when messages are physically delivered out of order
  (Secondary 1 is dropped first, so that m1 and m2 are sent in one batch, which is then delivered as m2, m1)
- retry of a dropped message (Iteration 3)
- retry with delayed delivery - several copies of a message arrive, only one is stored (Iteration 3)
- total order: a message after a gap is hidden until the missing message is retried (Iteration 3)
- catch-up of a restarted Secondary (additional test, not required by the task)
- heartbeat statuses: Healthy -> Unhealthy -> Healthy (additional)
- a retry with a 16 s pause is woken up when the Secondary becomes Healthy (additional)

### Acceptance Test

The acceptance test starts and stops the containers itself (via `docker compose`), so it is run from the host:

```
python -m tests.acceptance_test
```

Docker must be running. The test runs three scenarios one after another, each on a clean set of containers.

**Iteration 2** - all nodes are running, Secondary 2 is delayed by 5 seconds:

```text
Msg1, W=1 -> OK
Msg2, W=2 -> OK
Msg3, W=3 -> waits for delayed Secondary 2
Msg4, W=1 -> OK, does not wait for Msg3
```

Msg3 waits ~10 s: Secondary 2 first processes `[Msg1]` (5 s), then `[Msg2, Msg3, Msg4]` in one batch (5 s).
After replication completes, all nodes eventually contain `[Msg1, Msg2, Msg3, Msg4]`.

**Iteration 3** - Secondary 2 is not started at the beginning:

```text
1. Start M + S1
2. Msg1, W=1 -> OK
3. Msg2, W=2 -> OK
4. Msg3, W=3 -> waits (Secondary 2 is down)
5. Msg4, W=1 -> OK, not blocked by Msg3
6. Start S2  -> Msg3 is completed
7. S2 -> [Msg1, Msg2, Msg3, Msg4]
```

**Iteration 3 fix** - the web server is not blocked by waiting clients:

```text
1. Start M + S1 + S2, stop S2, wait until S2 is Unhealthy
2. 80 clients with W=3 -> all of them wait
3. W=2 message and GET /health -> answered immediately
4. Start S2 -> all 80 clients get an answer, S2 has all messages in the same order as the Master
```

Result:

```text
80 clients are waiting
W=2 message took 0.021 seconds, server says: {'status': 'ok', 'time to response (s)': 0.006}
GET /health took 0.012 seconds: {'http://secondary1:8000': 'Healthy', 'http://secondary2:8000': 'Unhealthy'}
All 80 W=3 clients answered 1.16s after S2 started
S2 has all 81 messages in the same order as the Master
```

All 80 clients share one `httpx.Client`: with a separate client per request the test itself was slow
(4 s on the client side, while the server answered in 0.01 s).

## Logging

View Docker logs:

```
docker compose logs master
docker compose logs secondary1
docker compose logs secondary2
```

Logs are also stored in the `logs/` directory, separately for the Master and each Secondary.

The logs include information about:

- received messages
- assigned sequence numbers
- write concern
- batch ACKs
- artificial replication delays
- messages waiting because of sequence gaps
- reordered delivery in the mocked transport
- failed batches and the pause before the next retry
- replication paused for an Unhealthy Secondary
- ignored duplicates
- cursor reset after a Secondary restart
- Secondary status changes (Healthy / Suspected / Unhealthy)

## Stop the System

```
docker compose down
```