# Mini-LevelDB

A Log-Structured Merge (LSM) Tree key-value storage engine built from scratch in modern **C++20**, featuring multi-level Leveled and Size-Tiered compaction, CRC32-protected segmented WAL recovery, lock-free-read PMR skip-list MemTables, double-hashing Bloom filters, block-restart SSTable indexing, and a sharded byte-bounded LRU block cache.

> Deep-dive documents: [Engineering.md](Engineering.md) · [test.md](test.md) · [results.md](results.md)

---

## Core Capabilities

- **Key-Value & Lifecycle API**: `put`, `get`, `erase`, `flush`, `close`, `get_stats`, plus configurable `Options` (`db_dir`, `CompactionType`, `SyncMode`, memory/compaction budgets, cache sizing).
- **Multi-Level Compaction Showdown (`CompactionStrategy`)**:
  - **Leveled Compaction (`L0`–`L6`)**: Key-range-overlap compaction, bounded SSTable splitting, zero-I/O trivial moves, and deeper-level overlap tombstone pruning to minimize space amplification (`~1.37x–1.45x`) and bound read fanout.
  - **Size-Tiered Compaction**: Tiered run merging to minimize write amplification (`~2.59x–3.61x` SST WA) and maximize sustained write throughput.
- **Strict WAL Durability & Recovery**:
  - Segmented WAL (`wal_XXXXXX.log`) with IEEE CRC32 record checksums, single-syscall POSIX `write()`, optional `SyncMode::kFsync` (including `fsync` on SSTs, `MANIFEST.tmp`, and directory), and per-MemTable WAL rotation + garbage collection after `MANIFEST` commits.
  - Validated across **220 real `kill -9` (`SIGKILL`) fault injections** across evolving DB lineages.
- **High-Throughput Read/Write Pipeline**:
  - Lock-free-read skip-list MemTable backed by `std::pmr::monotonic_buffer_resource` with bottom-up `acquire`/`release` linking.
  - Immutable `TableMeta` + refcounted `Version` replicated across **16 cache-line-aligned `SuperVersion` stripes** for contention-free concurrent reads (up to **11.93M ops/s** on 4 threads).
  - Key-range pruning + Kirsch-Mitzenmacher double-hashing Bloom filter (`10 bpk`, `k=7`) + SST v3 intra-block restart binary search + **16-shard byte-bounded LRU block cache** + **LRU `pread()` FD cache**.

---

## Architecture

```mermaid
flowchart TD
    User([Application]) -->|Put / Erase| WAL["Segmented WAL (CRC32 + Optional fsync)"]
    User -->|Put / Erase| MemTable["Active MemTable (PMR Skip-List)"]
    User -->|Get| ReadPath["16-Stripe SuperVersion Snapshot"]

    MemTable -.->|Size >= Threshold + Backpressure| ImmMemTable["Immutable MemTable Queue"]
    WAL -->|CRC32 Crash Recovery| MemTable

    subgraph Background Thread
        Compactor((Flusher & Compactor))
        ImmMemTable -->|Flush + Rotate WAL| Compactor
        Compactor -->|Write SST v3| L0["Level 0 SSTables (Overlapping)"]
        L0 -->|Leveled / Size-Tiered| L1["Levels 1..6 SSTables + MANIFEST"]
    end

    ReadPath -->|1. Lock-Free Skip-List| MemTable
    ReadPath -->|2. Immutable Queue| ImmMemTable
    ReadPath -->|3. Range Prune + Bloom| Cache["16-Shard LRU Block Cache"]
    Cache -->|Miss: pread FD Cache| L0
    Cache -->|Miss: pread FD Cache| L1
```

---

## Build, Test & Benchmark

### 1. Release Build & Full 33-Test Suite (Unit + Integration + Stress/kill-9)

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j
ctest --test-dir build --output-on-failure
```

Filter by tier:
```bash
ctest --test-dir build -L unit --output-on-failure
ctest --test-dir build -L integration --output-on-failure
ctest --test-dir build -L stress --output-on-failure
```

### 2. Sanitizer Builds (ASan+UBSan and TSan)

```bash
# AddressSanitizer + UndefinedBehaviorSanitizer
cmake -S . -B build-asan -DMINI_LEVELDB_SANITIZERS=ON -DCMAKE_BUILD_TYPE=Debug
cmake --build build-asan -j
ctest --test-dir build-asan --output-on-failure

# ThreadSanitizer
cmake -S . -B build-tsan -DMINI_LEVELDB_TSAN=ON -DCMAKE_BUILD_TYPE=Debug
cmake --build build-tsan -j
ctest --test-dir build-tsan --output-on-failure
```

### 3. Benchmark Suite (`mini_kv_bench`)

```bash
# Correctness check
./build/mini_kv_bench --correctness

# Side-by-side Leveled vs Size-Tiered comparison (100k ops, 10k keys, 64KB memtable)
./build/mini_kv_bench --ops 100000 --keys 10000 --value-size 128 \
  --memtable-kb 64 --l1-max-kb 256 --target-sst-kb 64 --compare

# Zipfian hot-key distribution & multi-threaded scaling
./build/mini_kv_bench --ops 200000 --keys 5000 --value-size 128 \
  --memtable-kb 64 --read-ratio 90 --threads 4 --zipf --compare
```

---

## Project Layout

- `include/mini_leveldb/`: Public headers (`mini_kv_store.h`, `options.h`, `mem_table.h`, `compaction.h`, `coding.h`, `crc32.h`, `db_format.h`).
- `src/`: Storage engine (`mini_kv_store.cpp`), PMR skip-list (`mem_table.cpp`), and Leveled/Size-Tiered compaction (`compaction.cpp`).
- `tests/`: Layered test suites (`unit_tests.cpp`, `engine_tests.cpp`, `stress_tests.cpp` with 220x `kill -9` injection).
- `bench/`: Throughput, latency percentile, WA/SA, and multi-threaded benchmark runner (`mini_kv_bench.cpp`).
- `.github/workflows/ci.yml`: Linux CI matrix across GCC Release, Clang ASan+UBSan, and Clang TSan.
