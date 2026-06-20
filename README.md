# Distributed Graph Database in Go

## 📖 Overview

This project is a high-performance **Distributed Graph Database** built from scratch in **Go**. It is designed to handle large-scale graph data by partitioning (sharding) data across multiple nodes. The system supports distributed graph traversal algorithms like **BFS** and **Dijkstra** and features a **Leader-Follower replication** model for high availability.

The system is built without heavy external cluster dependencies (like Kubernetes or Zookeeper) for this version, relying instead on a custom **Query Router** and **Static Sharding** configuration to orchestrate data across process-based shards.

---

## ✨ Features

- **Distributed Architecture**: Data is sharded across multiple nodes using Source-Based Partitioning.
- **High Performance Storage**: Uses **BadgerDB**, an embeddable, prolonged persistent key-value store, optimization for fast lookups.
- **gRPC Communication**: All internal and external communication happens via high-performance **gRPC** utilizing **Protobuf**.
- **Query Router**: A smart middleware that routes client requests to the correct shard and aggregates results.
- **Distributed Algorithms**:
  - **Distributed BFS** (Breadth-First Search)
  - **Distributed Dijkstra** (Shortest Path with Weights)
- **Replication (Basic)**: Leader-Follower architecture with Heartbeat mechanisms for basic failure detection.
- **Scalable Adjacency Management**: Uses prefix-scanning for efficient edge retrieval.

---

## 🛠 Tech Stack

- **Language**: Go (Golang)
- **Communication**: gRPC, Protocol Buffers
- **Storage Engine**: BadgerDB (v4)
- **Consensus/Coordination**: Custom Leader Election (based on Raft concepts)
- **Graph Algorithms**: Custom Distributed Implementations

---

## 📂 Folder Structure

```
├── cmd/
│   ├── client/         # End-to-End Test Client
│   ├── router/         # Query Router Service Entrypoint
│   └── shard_server/   # Shard Server Entrypoint
├── internal/
│   ├── algorithms/     # Distributed Graph Algorithms (BFS, Dijkstra)
│   ├── config/         # Configuration & Sharding Logic
│   ├── graph/          # Shard Server Implementation (gRPC Handlers)
│   ├── replication/    # Replication Manager (Heartbeats, Log)
│   ├── router/         # Router Service Logic
│   └── storage/        # BadgerDB Storage Wrapper
├── pkg/
│   ├── graph_v1/       # Generated Go Code for Public API
│   └── internal_v1/    # Generated Go Code for Internal API
├── proto/              # Protocol Buffer Definitions
│   ├── graph.proto     # Public API definition
│   └── internal.proto  # Internal Inter-node API
└── scripts/            # Deployment Scripts (e.g., start_local.ps1)
```

---

## 🔌 API Overview

The system exposes a public gRPC API (`GraphService`) via the **Query Router**.

### Graph Operations
- **`AddNode(Node)`**: Creates a new node.
- **`AddEdge(Edge)`**: Creates a directed edge with a weight.
- **`GetNode(NodeId)`**: Retrieves node metadata.
- **`GetNeighbors(NodeId)`**: Returns a list of neighbor IDs.
- **`ShortestPath(Start, End, Algo)`**: Finds the shortest path using `BFS` or `Dijkstra`.

---

## 🚀 Getting Started (Local Setup)

### Prerequisites
- **Go 1.22+** installed.
- **Protoc** compiler installed (if regenerating protos).
- **PowerShell** (for the provided startup script on Windows).

### 1. Clone & Build
```powershell
# Clone the repository
git clone <repository-url>
cd distributed-graph-db

# Install dependencies
go mod tidy

# Build binaries (optional, script does this too)
go build -o shard_server.exe ./cmd/shard_server
go build -o router.exe ./cmd/router
go build -o client.exe ./cmd/client
```

### 2. Run the Cluster
We provide a helper script to spin up **3 Shard Servers** and **1 Query Router** locally.

```powershell
.\scripts\start_local.ps1
```

This will:
- Create `data/shard{1,2,3}` directories.
- Start Shard 1 (Leader) on port `50051`.
- Start Shard 2 & 3 (Followers) on ports `50052, 50053`.
- Start Query Router on port `8080`.

### 3. Run the Test Client
Once the cluster is running, use the test client to verify operations.

```powershell
.\client.exe
```

The client will:
1. Connect to the Router (`:8080`).
2. Create a sample graph (`A -> B -> C -> D`).
3. Execute a **Distributed BFS** request.
4. Execute a **Distributed Dijkstra** request.
5. Pring the results to the console.

---

## ⚙️ Configuration & Environment

The system relies on command-line flags for configuration.

**Shard Server Flags:**
- `-port`: Port to listen on (default `50051`).
- `-db`: Path to data directory (default `./db`).
- `-shard`: Unique Shard ID (e.g., `shard1`).
- `-role`: `LEADER` or `FOLLOWER`.
- `-peers`: Comma-separated list of peer addresses.

**Router Flags:**
- `-port`: Port to listen on (default `8080`).
- `-shards`: Comma-separated list of shard addresses (static map).

---

## ❓ Troubleshooting

**1. "Failed to connect" errors:**
- Ensure the `start_local.ps1` script is keeping these processes alive (check for new windows or background jobs).
- Check standard Windows Firewall settings allowing the ports `50051-50053` and `8080`.

**2. "Value log truncate required":**
- BadgerDB may require value log truncation if a previous run crashed. The current code opens Badger with default settings which usually auto-recovers, but deleting the `data/` folder for a fresh start often fixes persistent storage corruption during dev.

**3. Protobuf import errors:**
- If you regenerate protos, ensure you use the relative path flags correctly as seen in the development logs:
  ```bash
  protoc --go_out=. --go_opt=paths=source_relative ...
  ```

---

## 🔮 Future Improvements
- Dynamic Sharding & Consistent Hashing.
- Full RAFT Consensus Implementation.
- Persistent WAL (Write-Ahead-Log) for Replication.
- Advanced Graph Query Language (like Cypher/GQL) support.
