# CAP experiment: results

Run 2026-12-09 12:24 with `bash cap/cap_test.sh run`. Three Cassandra 4.1 nodes, replication factor 3,
one row `cap.alerts` with key ATL. Each operation is coordinated by the node in the second column.
Steps: 1 all connected; 2 node3 cut off; 3 node3 back; 4 node1 alone; 5 everyone back.

| Step | Sent to | Operation | Consistency | Result |
|---|---|---|---|---|
| 1 | node1 | write 0.20 | ALL | OK |
| 1 | node1 | read | ONE | read **0.2** |
| 1 | node2 | read | ONE | read **0.2** |
| 1 | node3 | read | ONE | read **0.2** |
| 2 | node1 | write 0.50 | ONE | OK |
| 2 | node1 | write 0.90 | QUORUM | OK |
| 2 | node1 | write 0.99 | ALL | **refused** (Unavailable: needs 3 copies, 2 reachable) |
| 2 | node1 | read | QUORUM | read **0.9** |
| 2 | node3 | read | ONE | read **0.2** |
| 2 | node3 | read | QUORUM | **refused** (Unavailable: needs 2 copies, 1 reachable) |
| 2 | node3 | write 0.10 | QUORUM | **refused** (Unavailable: needs 2 copies, 1 reachable) |
| 3 | node3 | read | QUORUM | read **0.9** |
| 3 | node3 | read | ONE | read **0.9** |
| 4 | node1 | write 0.70 | ONE | OK |
| 4 | node1 | write 0.75 | QUORUM | **refused** (Unavailable: needs 2 copies, 1 reachable) |
| 4 | node1 | read | ONE | read **0.7** |
| 4 | node1 | read | QUORUM | **refused** (Unavailable: needs 2 copies, 1 reachable) |
| 5 | node2 | read | QUORUM | read **0.9** |
| 5 | node2 | read | ALL | read **0.7** |
