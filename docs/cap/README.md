# The CAP trade-off in AERO

The CAP theorem is about what a distributed store does when its nodes cannot reach each other (a
network **P**artition). It then has to choose, for each request, between:

* **C**onsistency: every read sees the latest acknowledged write, or the request fails;
* **A**vailability: every request gets an answer, possibly an old one.

Without a partition a store can give both. With one, a node cut off from the others can either answer
from what it has (A, the answer may be stale) or refuse (C). This document places each store of the
project on that scale and measures the choice on a three-node Cassandra.

## The stores of the project

| Store | Role | During a partition | Leans to | Measured |
|---|---|---|---|---|
| Kafka, 3 brokers | Event log between the sources and Spark | A partition accepts writes only while 2 copies are in sync (`min.insync.replicas=2`, producer `acks=all`), and an out-of-sync broker is never elected leader | **CP** | A broker killed during a replay: no message lost or duplicated ([cluster README](../cluster/README.md#kafka-with-three-brokers)) |
| HDFS | Master dataset, stream checkpoint | All metadata is on the single NameNode. A client that cannot reach it can neither read nor write | **CP** (and the NameNode is a single point of failure) | A DataNode lost: reads continue from the other copy ([cluster README](../cluster/README.md#losing-a-datanode)) |
| Cassandra | Serving store of the stream's windows and alerts | Every node answers. The consistency level of each request decides whether it needs a majority | **AP**, or CP per request | Below |
| Elasticsearch | Search store of the same results | Writes need the primary shard, and the cluster needs a majority of master-eligible nodes to elect a master. The minority side refuses writes | **CP** for writes | One node here: nothing to partition |

The speed layer therefore keeps its input in a CP log (Kafka) and its output in an AP store
(Cassandra). This fits the Lambda architecture: the stream's results can always be recomputed from the
log and, later, are replaced by the batch layer, so a stale window on the dashboard is acceptable;
a lost event is not.

## Experiment on three Cassandra nodes

[cap/cap_test.sh](../../cap/cap_test.sh) starts three Cassandra 4.1 nodes
([cap/docker-compose.yml](../../cap/docker-compose.yml)) with a keyspace whose rows are stored on all
three (replication factor 3), and writes and reads one value, the delay rate of an alert for ATL.

A partition is made by **disconnecting a node from the Docker network**, not by stopping it: the node
keeps running and keeps answering requests sent to it, which is the situation CAP describes. The script
waits until the nodes have marked each other down before sending requests.

Each request carries a consistency level: how many of the 3 copies must answer.

| Level | Copies needed | With 3 copies |
|---|---|---|
| ONE | 1 | 1 |
| QUORUM | a majority | 2 |
| ALL | all | 3 |

```bash
docker stop aero-control-plane aero-worker aero-worker2   # memory: stop the kind cluster first
bash cap/cap_test.sh up      # about 4 minutes, the nodes join one at a time
bash cap/cap_test.sh run     # about 1 minute
bash cap/cap_test.sh down
```

### Results

Run of 9 December 2026 ([results.md](results.md)):

| Step | Situation | Sent to | Operation | Level | Result |
|---|---|---|---|---|---|
| 1 | All connected | node1 | write 0.20 | ALL | OK |
| 1 | | node1, node2, node3 | read | ONE | 0.2 on each |
| 2 | node3 cut off | node1 | write 0.50 | ONE | OK |
| 2 | | node1 | write 0.90 | QUORUM | OK |
| 2 | | node1 | write 0.99 | ALL | **refused**: needs 3 copies, 2 reachable |
| 2 | | node1 | read | QUORUM | 0.9 |
| 2 | | node3 | read | ONE | **0.2 (stale)** |
| 2 | | node3 | read | QUORUM | **refused**: needs 2 copies, 1 reachable |
| 2 | | node3 | write 0.10 | QUORUM | **refused**: needs 2 copies, 1 reachable |
| 3 | node3 back | node3 | read | QUORUM | 0.9 |
| 3 | | node3 | read | ONE | 0.9 |
| 4 | node1 alone | node1 | write 0.70 | ONE | OK |
| 4 | | node1 | write 0.75 | QUORUM | **refused**: needs 2 copies, 1 reachable |
| 4 | | node1 | read | ONE | 0.7 |
| 4 | | node1 | read | QUORUM | **refused** |
| 5 | All back | node2 | read | QUORUM | **0.9** |
| 5 | | node2 | read | ALL | 0.7 |

### What the results show

**Step 2, the majority side keeps working.** node1 and node2 still form a majority, so QUORUM
writes and reads succeed and agree (0.9). Only ALL is refused, since node3 cannot confirm.

**Step 2, the minority side shows the choice.** node3 alone has the old value.
* At **ONE** it answers 0.2 although 0.9 was acknowledged a moment earlier: **available, not
  consistent** (AP).
* At **QUORUM** it refuses to read and to write: **consistent, not available** (CP).

The same node, at the same moment, makes either choice; the client picks it per request.

**Step 3, the copies converge.** Once node3 is back, a QUORUM read compares copies, returns the
newest (0.9) and repairs node3, which then answers 0.9 at ONE too. This is eventual consistency.

**Steps 4 and 5, a write at ONE is not safe.** node1 alone accepts 0.70 at ONE. After the partition
heals, a QUORUM read sent to node2 still returns **0.9**: it asked node2 and node3, neither of which
has the write. Only ALL, which asks node1 too, returns 0.7. Cassandra keeps the value with the newest
timestamp (last write wins), so the write was not lost, but it was invisible to a majority read.
Hinted handoff delivers it later; the experiment did not measure when.

**The rule behind it.** With N copies, a write confirmed by W of them and a read asking R of them
always overlap in at least one copy when **R + W > N**. QUORUM + QUORUM is 2 + 2 > 3: every read sees
the latest write (step 2, node1). ONE + QUORUM is 1 + 2 = 3, not more than 3: a read can miss it
(step 5).

### What it means for AERO

The streaming job writes through the Spark Cassandra connector, at `LOCAL_QUORUM` by default; the
dashboard reads with the Python driver, at `LOCAL_ONE` by default. With three copies that is
W + R = 2 + 1 = 3: the stream's writes survive the loss of one node, and the dashboard always gets an
answer, sometimes an older window. That is the right choice for this data: a window is
recomputed from Kafka with the same key and overwrites itself, and the batch layer later replaces it.
A store of bookings or payments would instead read at QUORUM as well, and accept refusals during a
partition.

The project's own Cassandra ([k8s/cassandra.yaml](../../k8s/cassandra.yaml)) still has one node and
replication factor 1, because three nodes together with Kafka, Spark and HDFS do not fit in the 7.66 GB
of this machine ([cluster README](../cluster/README.md#memory)). The experiment runs separately for
that reason.

### Limits

* The three nodes are containers on one machine. A disconnected network interface is a clean
  partition: real networks also lose some packets, delay others, or cut a link in one direction only.
* The time the nodes took to notice the partition and to deliver hints was not measured.
* Lightweight transactions (Paxos, `IF` conditions), which give linearizable writes, were not tested.
