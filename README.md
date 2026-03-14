# Distributed Key-Value Store with Raft Consensus

A fault-tolerant, 3-node replicated key-value store implementing the Raft consensus algorithm. Built from scratch in Python to demonstrate leader election, quorum-based log replication, and automatic failure recovery.

## Overview

This project provides a robust distributed system prototype. It uses the Raft protocol to maintain strong consistency (CP property) across multiple replicas. The system behaves like a simple distributed database where clients can execute `PUT`, `GET`, and `DELETE` operations, even in the face of node failures or network partitions.

## Why This Project Matters

Distributed systems are the backbone of modern infrastructure. However, achieving agreement across a network of unreliable machines is a complex challenge. This project implements the Raft algorithm to solve the consensus problem, ensuring that as long as a majority of nodes are alive, the system remains available and consistent. It showcases:
*   **Decoupled State Machines**: Log-based replication for deterministic state updates.
*   **Consensus-driven Elections**: Securely picking a leader without human intervention.
*   **Idempotency & Safety**: Handling retries and network delays without data corruption.

## System Architecture

The following diagram illustrates the flow of a write request (`PUT`) through the cluster:

```mermaid
sequenceDiagram
    participant Client
    participant Leader as Node 0 (Leader)
    participant Follower1 as Node 1 (Follower)
    participant Follower2 as Node 2 (Follower)

    Note over Leader, Follower2: Cluster State: Term 1
    Client->>Leader: PUT user123 = "Hello"
    Note right of Leader: Append to local log
    Leader->>Follower1: AppendEntries (Entry, Term 1)
    Leader->>Follower2: AppendEntries (Entry, Term 1)
    Follower1->>Leader: Success (Ack)
    Note right of Leader: Majority Quorum Reached (2/3)
    Note right of Leader: Commit Index Updated
    Leader-->>Client: Success (Committed)
    
    Leader->>Follower1: AppendEntries (Heartbeat / Commit Update)
    Leader->>Follower2: AppendEntries (Heartbeat / Commit Update)
    Follower2->>Leader: Success (Ack)
    
    Note over Leader, Follower2: State Machine Updated on all nodes
```

## Features

- **Leader Election**: Term-based elections with randomized timeouts (150ms–300ms logic) to prevent split-brain.
- **Log Replication**: Quorum-based commits ensure that writes are only acknowledged after being stored on a majority of nodes.
- **Strong Consistency**: Operations are blocked until committed, ensuring all clients see the most recent data.
- **Automatic Failure Recovery**: Followers automatically transition to candidates if the leader fails.
- **Persistence**: Essential state (term, voted_for, log) is persisted to local storage to survive node restarts.
- **Client Redirection**: If a client sends a request to a follower, they are automatically redirected to the current known leader.
- **Idempotency**: Unique request identifiers prevent duplicate command execution during network retries.

## Tech Stack

- **Language**: Python 3.8+
- **Concurrency**: `threading` (Multi-threaded RPC server and timers)
- **Networking**: `socket` (TCP-based custom RPC layer)
- **Data Serialization**: `json`
- **Dependency**: **None** (Standard Library only)

## How to Run

1.  **Clone the Repository**:
    ```bash
    git clone https://github.com/yourusername/distributed-kv-raft.git
    cd distributed-kv-raft
    ```
2.  **Start the Cluster**:
    The system is pre-configured to run a 3-node cluster on `localhost`.
    ```bash
    python3 cluster.py
    ```
3.  **Interact via CLI**:
    Once the cluster stabilizes (about 5 seconds), use the interactive CLI.

## Example Commands

```text
# Insert or update a key
> PUT user_1 "Alice"

# Retrieve a value
> GET user_1

# Delete a key
> DELETE user_1

# Exit the simulation
> EXIT
```

## Demo: Sample Run

```text
Node 0 started as FOLLOWER on 127.0.0.1:5000
Node 1 started as FOLLOWER on 127.0.0.1:5001
Node 2 started as FOLLOWER on 127.0.0.1:5002

# Node 0 times out first
Node 0 transitioning to CANDIDATE (Term 1)
Node 0 became LEADER (Term 1)

# Client performs a write
> PUT user123 HelloRaft
Node 0 applied log 1: {'type': 'PUT', 'key': 'user123', 'value': 'HelloRaft'}
Success from Node 0: {'success': True, 'msg': 'Committed'}

# Simulating leader failure (Kill Node 0)
# Node 1 and 2 detect heartbeat timeout after ~3s
Node 1 transitioning to CANDIDATE (Term 2)
Node 1 became LEADER (Term 2)
```

## Failure Scenarios Tested

- **Leader Crash**: Verified that remaining nodes elect a new leader and continue service.
- **Network Partition**: Verified that only the partition with a majority can commit new writes.
- **Follower Re-joining**: A re-joined node successfully synchronizes its log with the leader.
- **Idempotent Retries**: Verified that multiple `PUT` requests with the same ID do not create duplicate log entries.

## Project Structure

```text
distributed-kv-raft/
├── raft_node.py       # Core Raft state machine logic
├── raft_rpc.py        # TCP RPC server and client implementation
├── cluster.py         # Cluster orchestration and client CLI
├── requirements.txt   # List of dependencies (Standard Library only)
├── README.md          # Comprehensive documentation
├── .gitignore         # Prevents pushing data files and cache
├── docs/              # Architecture diagrams and design docs
└── tests/             # Placeholder for unit and integration tests
```

## Future Improvements

- **Persistent Disk Storage**: Implementing a more robust WAL (Write Ahead Log).
- **Log Compaction / Snapshotting**: Snapshot the KV store to clear old log entries.
- **Docker Support**: Containerize nodes to simulate real network interfaces.
- **Dynamic Cluster Membership**: Ability to add/remove nodes at runtime.

## Known Limitations

- **In-Memory Storage**: While log metadata is persisted, the full state is mostly in-memory for this prototype.
- **Local Simulation**: All nodes run on the same machine (localhost); does not account for real WAN latency.
- **No TLS/Auth**: Communication between nodes and clients is unencrypted.
- **Read Consistency**: Currently, all reads are handled by the leader for strong consistency. Local follower reads are not yet implemented.
