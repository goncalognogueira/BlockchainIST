# BlockchainIST ⛓️

> **Work in progress** — Delivery 1 (Stages A.1, A.2, B.1 & B.2) completed. C are under active development.

A university project developed for the Distributed Systems course at Instituto Superior Técnico (2025/2026). BlockchainIST implements a simplified permissioned blockchain, inspired by Hyperledger Fabric, on top of which a basic cryptocurrency is built. The system follows an order-execute model with a central sequencer ensuring total order of transactions across replicated nodes.

---

## Overview

| | |
|---|---|
| **Context** | Academic project — Distributed Systems, IST 2025/2026 |
| **Team** | 3 developers |
| **Language** | Java 11 |
| **Communication** | gRPC (Protocol Buffers) |
| **Build** | Maven |

---

## Architecture

The system is composed of three types of processes:

**Clients** — Accept user commands from the console and forward requests to a known node via gRPC.

**Nodes (Fabric Peers)** — Maintain a local copy of the application state and the blockchain. Forward transactions to the sequencer and wait for atomic delivery before responding to clients.

**Sequencer** — Central ordering service. Receives individual transactions from nodes, groups them into blocks, and delivers them in total order. Nodes poll the sequencer for the next completed block.

```
Client → Node → Sequencer → (block delivery) → All Nodes
```

---

## Cryptocurrency Operations

| Operation | Description |
|---|---|
| `C <user> <wallet>` | Create a wallet |
| `E <user> <wallet>` | Remove a wallet (balance must be zero) |
| `T <user> <src> <dst> <amount>` | Transfer funds between wallets |
| `S <wallet>` | Query wallet balance |
| `B` | Read the local blockchain state |

A special wallet `bc` belonging to the central bank is pre-existing with a balance of 1000 units.

---

## Delivery Roadmap

| Stage | Description | Status |
|---|---|---|
| A.1 | Client-server architecture, cryptocurrency logic | Done |
| A.2 | Simplified sequencer integration (no blocks) | Done |
| B.1 | Block-based atomic broadcast, non-blocking client commands | Done |
| B.2 | Dynamic node join/leave, fault tolerance, client failover | Done |
| C.1 | Causal ordering for transfers | Planned |
| C.2 | Digital signatures for clients and sequencer | Planned |

---

## Setup & Usage

### Prerequisites
- Java 11+
- Maven

### Running the Sequencer

```bash
mvn exec:java -Dexec.args="3001"
```

### Running a Node

```bash
# Port, organisation name, sequencer address
mvn exec:java -Dexec.args="2001 OrgCoin localhost:3001"
```

### Running a Client

```bash
# One or more nodes: host:port:org
mvn exec:java -Dexec.args="localhost:2001:OrgCoin"
```

### Debug Mode

All processes support the `-Ddebug` flag to print internal events (request receipt, block creation, state updates) to stderr:

```bash
mvn exec:java -Ddebug -Dexec.args="..."
```

---

## Example Session

```
> C Alice cA 0 0
OK 1

> T BC bc cA 10 0 0
OK 2

> S cA 0 0
OK 3
10
```

---

## Contact

**Gonçalo Nogueira** — [github.com/goncalognogueira](https://github.com/goncalognogueira)

*Developed as part of the Distributed Systems course at Instituto Superior Técnico, 2025/2026.*