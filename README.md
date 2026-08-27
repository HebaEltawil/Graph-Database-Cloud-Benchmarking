# Graph Database Cloud Benchmarking Suite

A rigorous, fully automated benchmarking suite designed to compare **CognoDB Cloud** against four other distinct graph and relational implementations using the MovieLens 100K dataset under strict resource parity.

## 1. Executive Summary & Objective
The goal of this project is to conduct an honest, transparent, and reproducible performance evaluation of **CognoDB Cloud** alongside four alternative database systems:
1. **Neo4j AuraDB** (Managed Cloud Service)
2. **KùzuDB** (Embedded Persistent Graph Database)
3. **NetworkX** (In-Memory Python Graph Framework)
4. **SQLite Graph Model** (Relational Tables Indexing Graph Relationships)

This benchmark evaluates data ingestion throughput, multi-hop path traversals, lookups, aggregations, and concurrent execution parameters to discover architectural trade-offs.

The selection covers remote managed clouds (CognoDB, Neo4j Aura) to analyze network/infrastructure scaling, an embedded native graph (KùzuDB), a pure memory transient data structure (NetworkX), and a relational model (SQLite) to evaluate the fundamental contrast between index-free adjacency and relational B-tree query loops.

## 2. Benchmark Environment Specs
* **Dataset:** MovieLens 100K (1,682 Movie Nodes, 943 User Nodes, and exactly **100,000 `[:RATED]` relationships**).
* **Parity Constraints:** Cloud instances limited to Free Tier baselines (0.5 vCPU, 256 MB RAM, 1 GB Disk). Local environments restricted to single-threaded sequential workload sweeps to maintain algorithmic parity.

---

## 3. Comprehensive Performance Matrix

### A. Data Ingestion Throughput (100K Relationships)

| Platform | Total Wall-Clock Time (s) | Relationships / Second | Storage Type |
| :--- | :---: | :---: | :--- |
| **CognoDB Cloud** | 20.56 | 4,862.64 | Remote Cloud (Capped) |
| **Neo4j AuraDB** | 14.25 | 7,018.97 | Remote Cloud (Capped) |
| **KùzuDB** | 200.06 | 499.84 | Local Persistent Embedded |
| **NetworkX** | 3.89 | 25,688.06 | Pure In-Memory Transient |
| **SQLite Graph** | 0.32 | 313,543.36 | Local Disk-backed Relational|

### B. Query Latency Metrics (p50 / p95 in Milliseconds)
*Calculated across exactly 100 timed iterations following a dedicated warm-up run per workload.*

| Metric / Query Type | CognoDB Cloud | Neo4j Aura | KùzuDB | NetworkX | SQLite Graph |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **Point Lookup** | 133.14 / 140.95 | 61.15 / 64.46 | 0.63 / 1.10 | 0.00 / 0.00 | 0.03 / 0.04 |
| **Indexed Lookup** | 131.91 / 141.98 | 61.85 / 90.21 | 0.48 / 0.62 | 0.00 / 0.00 | 0.03 / 0.04 |
| **1-Hop Traversal** | 136.22 / 146.70 | 64.52 / 163.12 | 1.49 / 1.78 | 0.00 / 0.01 | 0.08 / 0.71 |
| **2-Hop Traversal** | 159.69 / 563.20 | 64.70 / 87.67 | 4.14 / 5.17 | 1.65 / 6.29 | 0.10 / 19.72 |
| **3-Hop Deep Path** | 138.44 / 199.31 | 65.09 / 85.42 | 11.13 / 13.56 | 2.25 / 4.96 | **390.25 / 4771.56** |
| **Aggregation Avg** | 132.49 / 139.21 | 63.97 / 279.49 | 1.16 / 1.38 | 0.02 / 0.14 | 0.04 / 0.12 |

### C. Concurrent Mixed Workload (Sustained Capacity)
* **CognoDB Cloud:** 62.40 Queries/Second (QPS) with 10 clients.
* **Neo4j AuraDB:** 107.78 Queries/Second (QPS) with 10 clients.

---

## 4. Deep Root-Cause Engineering Analysis
1. **The Relational Join Wall (SQLite Failure Case):** SQLite is exceptional at loading flat records (0.32 seconds) and basic point lookups. However, executing a **3-Hop Traversal causes its worst-case p95 tail latency to surge to 4,771.56 ms**. This happens because relational systems use computing-heavy B-Tree index table loops to link multi-step foreign keys, causing structural bottlenecking. Native Graph DBs scale predictably because they use direct pointer index-free adjacency.
2. **Cloud vs Local Embedded Latency Brackets:** Remote platforms (CognoDB, Neo4j) face inescapable network round-trip overheads, locking p50 benchmarks to ~60ms and ~130ms brackets. In contrast, local graph engines (KùzuDB, NetworkX) bypass external transport routing, completing queries in low sub-millisecond timelines.
3. **KùzuDB Ingestion Profile:** KùzuDB demonstrates slower row-by-row cypher insertion processing local overhead (200.06 seconds), yet achieves remarkable read stability under deeper path traversals.

---

## 5. Repository Layout & Automation Execution
```text
graph-db-benchmark/
├── data/
│   └── extracted/ml-100k/     # MovieLens 100K files
├── results/                   # All live reports generated on runtime
│   ├── cognodb_full_report.txt
│   ├── neo4j_full_report.txt
│   ├── kuzu_full_report.txt
│   ├── networkx_full_report.txt
│   └── sqlite_full_report.txt
├── src/
│   ├── cognodb_bench.py
│   ├── neo4j_bench.py
│   ├── kuzu_bench.py
│   ├── networkx_bench.py
│   └── sqlite_bench.py
├── .env.example
└── requirements.txt
```

### Reproducible Instructions
1. Clone this repository locally.
2. Build environment dependencies:
   ```bash
   python -m venv venv
   source venv/bin/activate  # On Windows: venv\Scripts\activate
   pip install -r requirements.txt
   ```
3. Update `.env` based on `.env.example` with correct active credentials.
4. Execute individual baseline drivers to recreate target output arrays:
   ```bash
   python src/cognodb_bench.py
   python src/neo4j_bench.py
   python src/kuzu_bench.py
   python src/networkx_bench.py
   python src/sqlite_bench.py
   ```
