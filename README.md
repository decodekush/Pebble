# Mini-LevelDB

[![C++20](https://img.shields.io/badge/C%2B%2B-20-00599C?style=flat-square&logo=cplusplus)](CMakeLists.txt)
[![CMake](https://img.shields.io/badge/CMake-3.20%2B-064F8C?style=flat-square&logo=cmake)](CMakeLists.txt)
[![Tests](https://img.shields.io/badge/Tests-33%2F33%20Passing-2EA043?style=flat-square)](test.md)
[![Crash Recovery](https://img.shields.io/badge/Crash%20Recovery-220%C3%97%20SIGKILL-8957E5?style=flat-square)](tests/stress_tests.cpp)
[![Sanitizers](https://img.shields.io/badge/CI-ASan%20%7C%20UBSan%20%7C%20TSan-orange?style=flat-square)](.github/workflows/ci.yml)

A high-throughput **Log-Structured Merge (LSM) Tree** key-value storage engine built from first principles in modern **C++20**. Designed to study and eliminate read, write, and space amplification bottlenecks, it supports pluggable **Leveled (`L0`–`L6`)** and **Size-Tiered** compaction strategies, CRC32-protected segmented WAL crash recovery, lock-free-read PMR skip-list MemTables, Kirsch-Mitzenmacher Bloom filters, SSTable v3 intra-block restart indexing, and a 16-stripe `SuperVersion` + 16-shard LRU read pipeline.

> **Deep-Dive Documentation:** [**Engineering.md**](Engineering.md) (Architecture & Internals) · [**test.md**](test.md) (3-Tier Suite & 220× `kill -9`) · [**results.md**](results.md) (Benchmarks & Optimization Impact)

---

## Key Engineering Highlights

- **Pluggable Multi-Level Compaction (`CompactionStrategy`)**
  - **Leveled (`L0`–`L6`)**: Key-range-overlap compaction (`LeveledCompaction`), bounded SSTable splitting (`target_sst_file_size`), zero-I/O trivial moves when downstream levels do not overlap, and deeper-level overlap checks before purging tombstones — holding space amplification to **`1.35x`–`1.37x`** in 100k-op mixed benchmarks.
  - **Size-Tiered**: Bounded tiered run merging (`SizeTieredCompaction` via `size_tiered_trigger`) optimized for sustained writes — cutting SST write amplification to **`3.61x`** under uniform write-heavy churn.
  - **Write Stall & Backpressure**: Bounding immutable MemTable queues (`max_immutable_memtables`) and `L0` file buildup (`l0_stop_writes_trigger`) prevents unbounded read degradation and tail-latency collapse under write bursts.
- **Lock-Free-Read MemTable & Contention-Free Versioning**
  - Skip-list `mem_table` backed by `std::pmr::monotonic_buffer_resource` with bottom-up `acquire`/`release` atomic pointer linking so concurrent readers proceed lock-free against a writer (including zero-leak node rollback and level-0 linking safety).
  - Immutable `TableMeta` descriptors and refcounted `Version` state replicated across **16 cache-line-aligned `SuperVersion` stripes** with sharded **`HotStatStripe`** counters — scaling 4-thread concurrent SST reads to **`11.93M ops/s`**.
- **SSTable v3 Storage Layout, Bloom Filters & Sharded Caching**
  - **Intra-Block Restart Indexing (`block_restart_interval = 8`)**: Compact v3 data blocks searched via intra-block restart binary search rather than full-file or full-block linear scans.
  - **Kirsch-Mitzenmacher Double-Hashing Bloom Filters**: Configurable allocation (`bloom_bits_per_key = 10`, `k = 7`) filters negative lookups before touching data blocks.
  - **Two-Tier Read Cache**: **16-shard byte-bounded LRU block cache** (`ShardedBlockCache`, `8 MiB` default) paired with an **LRU `pread()` file-descriptor cache** (`fd_cache_capacity = 128`) for parallel positional reads without descriptor thrashing.
- **Strict WAL Durability & Recovery**
  - Segmented Write-Ahead Logs (`wal_XXXXXX.log`) written via single-syscall POSIX `write()` with IEEE CRC32 record checksums, configurable `SyncMode` (`kNone`, `kFlushOnly`, `kFsync` including `fsync()` on WAL, SSTables, `MANIFEST.tmp`, and directory), per-MemTable WAL rotation, and safe WAL garbage collection after atomic `MANIFEST` commits.
  - Empirically verified across **220 real `kill -9` (`SIGKILL`) fault injections** across evolving DB lineages.

---

## Architecture

```mermaid
flowchart TD
    App(["Application Thread"]) -->|"Put / Erase"| WAL["Segmented WAL (IEEE CRC32 + SyncMode)"]
    App -->|"Put / Erase"| Active["Active MemTable (PMR Skip-List)"]
    App -->|"Get"| SV["16-Stripe SuperVersion Snapshot"]

    Active -.->|"Bytes >= Threshold + Backpressure"| Imm["Immutable MemTable Queue"]
    WAL -->|"CRC32 Crash Recovery"| Active

    subgraph BG ["Background Flusher & Compactor"]
        direction TB
        Worker(("Compactor Thread"))
        Imm -->|"Flush + Rotate WAL"| Worker
        Worker -->|"Write SST v3 + Bloom"| L0["Level 0 SSTables (Overlapping Ranges)"]
        L0 -->|"Leveled L0..L6 / Size-Tiered"| LN["Levels 1..6 SSTables + Atomic MANIFEST"]
    end

    SV -->|"1. Lock-Free Acquire/Release"| Active
    SV -->|"2. Check Frozen Queue"| Imm
    SV -->|"3. Range Prune + Bloom"| Cache["16-Shard Byte-Bounded LRU Block Cache"]
    Cache -->|"Miss: pread() FD Cache"| L0
    Cache -->|"Miss: pread() FD Cache"| LN
```

---

## Performance & Compaction Trade-Offs

All benchmarks were measured on Release builds via [`bench/mini_kv_bench.cpp`](bench/mini_kv_bench.cpp). Full methodology and hardware/workload breakdowns are recorded in [`results.md`](results.md).

### 1. Baseline vs. Optimized Engine

Replacing single-level full-tree `L0 -> L1` compaction, lock-contended reads, and uncached linear SST scans produced **`14.7x`–`103.0x`** gains across read throughput, tail latency, and write drain:

| Benchmark Workload | Baseline Engine | Optimized Engine | Improvement |
| --- | ---: | ---: | ---: |
| **5k Keys SST Reads (Leveled, 1 Thread)** | `67,561 ops/s` | `3,996,310 ops/s` | **59.2x faster** |
| **5k Keys SST Reads (Leveled, 4 Threads)** | `168,393 ops/s` | `11,925,300 ops/s` | **70.8x faster** |
| **5k Keys SST Reads (Size-Tiered, 1 Thread)** | `65,995 ops/s` | `4,344,350 ops/s` | **65.8x faster** |
| **5k Keys SST Reads (Size-Tiered, 4 Threads)** | `166,966 ops/s` | `10,601,400 ops/s` | **63.5x faster** |
| **8k `read_heavy` Lookup `p50` (Leveled)** | `15.63 us` | `0.50 us` | **31.3x lower** |
| **8k `read_heavy` Lookup `p99` (Leveled)** | `186.38 us` | `13.50 us` | **Lower `p99` tail** |
| **8k `read_heavy` Lookup `p99` (Size-Tiered)** | `180.21 us` | `1.75 us` | **103.0x lower** |
| **20k Unique Keys (`put + close_drain`, Leveled)** | `12.425 s` | `0.846 s` | **14.7x faster** |
| **40k Mixed Reads (20k Hit + 20k Miss, Leveled)** | `129,217 ops/s` | `2,522,250 ops/s` | **19.5x faster** |
| **40k Mixed Reads (20k Hit + 20k Miss, Size-Tiered)** | `115,883 ops/s` | `4,267,290 ops/s` | **36.8x faster** |

<details>
<summary>Baseline CPU Flamegraph Evidence (Pre-Optimization Bottleneck)</summary>

In the initial engine baseline, CPU profiling captured **93.02%** of total samples (`133,779,240`) inside `mini_kv_store::background_compaction_routine` (`83.72%` / `120,401,316` samples inside `mini_kv_store::compact_level0_to_level1`), driven by repeated full `L0`→`L1` merges (`close_drain = 12.316 s` on 20k keys). Inspect the interactive SVG in [`docs/flamegraph.svg`](docs/flamegraph.svg) and root-cause write-up in [`Engineering.md`](Engineering.md).

![Baseline CPU Flamegraph](docs/flamegraph.png)

</details>

### 2. Compaction Strategy & Durability Showdown

**100,000-op Comparison** (`10k` keys, `128 B` values, `--memtable-kb 64 --l1-max-kb 256 --target-sst-kb 64`):

| Workload | Strategy | Throughput | Get `p50` / `p99` | SST Write Amp | Space Amp |
| --- | --- | ---: | ---: | ---: | ---: |
| **Uniform `write_heavy`** | Leveled (`L0`–`L6`) | `137,187 ops/s` | — | `6.63x` | **`1.37x`** |
| **Uniform `write_heavy`** | Size-Tiered | **`259,129 ops/s`** | — | **`3.61x`** | `2.29x` |
| **Uniform `read_heavy`** | Leveled (`L0`–`L6`) | `845,915 ops/s` | `0.50 us` / `1.92 us` | — | **`1.37x`** |
| **Uniform `read_heavy`** | Size-Tiered | **`1,007,740 ops/s`** | `0.50 us` / **`1.46 us`** | — | `2.04x` |
| **Zipfian `read_heavy`** | Leveled (`L0`–`L6`) | `1,085,340 ops/s` | `0.33 us` / `1.71 us` | — | **`1.35x`** |
| **Zipfian `read_heavy`** | Size-Tiered | **`1,194,050 ops/s`** | `0.33 us` / **`1.33 us`** | — | `1.63x` |

**Durability Trade-Off** (`2,000 ops`, `90%` writes):
- **Leveled**: `SyncMode::kFlushOnly` = **`353,873 ops/s`** (`put_p50 = 2.38 us`) vs. `SyncMode::kFsync` = **`38,642 ops/s`** (`put_p50 = 27.13 us`).
- **Size-Tiered**: `SyncMode::kFlushOnly` = **`364,072 ops/s`** vs. `SyncMode::kFsync` = **`37,468 ops/s`**.

---

## Quickstart

### Build & Run Demo

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j
./build/mini_leveldb_demo
```

### C++20 Library Example

```cpp
#include <iostream>
#include "mini_leveldb/mini_kv_store.h"

int main() {
    auto opts = Options::HighThroughput("./my_db", CompactionType::kLeveled);
    opts.wal_sync = SyncMode::kFsync;

    mini_kv_store store(opts);

    store.put("user:1001", "alice");
    store.put("user:1002", "bob");
    store.erase("user:1002");
    store.flush();

    std::string val = store.get("user:1001");
    EngineStats stats = store.get_stats();
    std::cout << "val=" << val
              << " cache_hit_rate=" << stats.cache_hit_rate()
              << " sst_wa=" << stats.sst_write_amplification()
              << " compactions=" << stats.compactions_completed << "\n";

    store.close();
    return 0;
}
```

### Consume via Installed CMake Package

```bash
cmake --install build --prefix /usr/local
```

```cmake
find_package(mini_leveldb REQUIRED)
target_link_libraries(your_app PRIVATE mini_leveldb::mini_leveldb)
```

<details>
<summary>Configuration Reference (`include/mini_leveldb/options.h`)</summary>

| Option | Default | Role |
| --- | --- | --- |
| `db_dir` | `"."` | Directory storing SSTables, `MANIFEST`, and `wal_XXXXXX.log`. |
| `compaction_type` | `CompactionType::kLeveled` | Compaction strategy (`kLeveled` or `kSizeTiered`). |
| `memtable_size_threshold` | `4096` | Byte budget before freezing the active PMR skip-list MemTable. |
| `max_immutable_memtables` | `4` | Backpressure cap on queued immutable MemTables pending flush. |
| `l0_compaction_trigger` / `l0_stop_writes_trigger` | `4` / `12` | `L0` file thresholds for background scheduling and write stalls. |
| `size_tiered_trigger` | `4` | Tiered run merge trigger for `CompactionType::kSizeTiered`. |
| `l1_max_bytes` / `level_size_multiplier` / `num_levels` | `0` / `10` / `7` | Leveled capacity sizing (`0` = auto `10 * memtable_size_threshold`, min `40960`) over `L0`–`L6`. |
| `target_sst_file_size` | `0` | SST split size (`0` = auto `2 * memtable_size_threshold`, min `8192`). |
| `block_size` / `block_restart_interval` | `4096` / `8` | SST v3 data block size and intra-block restart stride. |
| `block_cache_bytes` / `fd_cache_capacity` | `8 MiB` / `128` | 16-shard byte-bounded block LRU budget and open FD LRU capacity. |
| `bloom_bits_per_key` | `10` | Kirsch-Mitzenmacher Bloom filter allocation (`10 bpk`, `k=7`). |
| `wal_sync` | `SyncMode::kFlushOnly` | `kNone`, `kFlushOnly` (OS page cache write), or `kFsync` (POSIX `fsync()` durability). |

`Options::HighThroughput(dir, compaction_type)` configures production-oriented defaults (`256 KiB` MemTable, `1 MiB` `L1`, `256 KiB` SST target, `32 MiB` block cache).

</details>

---

## Testing & Verification

The project ships with **33 automated CTest cases** across three verification tiers plus a Linux CI matrix (GCC Release, Clang ASan+UBSan, Clang TSan) defined in [`.github/workflows/ci.yml`](.github/workflows/ci.yml):

| Suite | CTest Scope | Release Time | Coverage |
| --- | --- | ---: | --- |
| **Unit (`unit.*`)** | 7 tests (`unit` label) | `0.04 s` | Varint coding, IEEE CRC32, DB internal keys, Bloom FPR, PMR skip-list ordering & rollback, SST v3 block restarts, sharded LRU eviction |
| **Integration (`engine.*`)** | 23 tests (14 labeled `integration`) | `0.38 s` | End-to-end CRUD, cross-level tombstones, WAL rotation/CRC corruption truncation, `db_dir` isolation, Leveled `L0`–`L6` & Size-Tiered persistence, obsolete SST reclamation, concurrent R/W |
| **Stress & Crash (`stress.*`)** | 3 tests (`stress` label) | `4.09 s` | Concurrent R/W under Leveled & Size-Tiered compaction plus **220 real `kill -9` (`SIGKILL`) fault injections** across evolving DB lineages |
| **Total** | **33 / 33 passed** | **`4.58 s`** | Zero failures in Release (`4.58 s`), Clang ASan+UBSan (`13.15 s`), and Clang TSan (`17.65 s`) |

```bash
# Run full 33-test suite
ctest --test-dir build --output-on-failure

# Filter by CTest label
ctest --test-dir build -L unit --output-on-failure
ctest --test-dir build -L integration --output-on-failure
ctest --test-dir build -L stress --output-on-failure

# AddressSanitizer + UndefinedBehaviorSanitizer
cmake -S . -B build-asan -DMINI_LEVELDB_SANITIZERS=ON -DCMAKE_BUILD_TYPE=Debug
cmake --build build-asan -j
ctest --test-dir build-asan --output-on-failure

# ThreadSanitizer
cmake -S . -B build-tsan -DMINI_LEVELDB_TSAN=ON -DCMAKE_BUILD_TYPE=Debug
cmake --build build-tsan -j
ctest --test-dir build-tsan --output-on-failure
```

---

## Benchmarking (`mini_kv_bench`)

```bash
# Built-in benchmark correctness check
./build/mini_kv_bench --correctness

# Side-by-side Leveled vs Size-Tiered comparison (100k ops, 10k keys, 128B values)
./build/mini_kv_bench --ops 100000 --keys 10000 --value-size 128 \
  --memtable-kb 64 --l1-max-kb 256 --target-sst-kb 64 --compare

# Zipfian hot-key distribution & 4-thread read-heavy scaling
./build/mini_kv_bench --ops 200000 --keys 5000 --value-size 128 \
  --memtable-kb 64 --read-ratio 90 --threads 4 --zipf --compare
```

---

## Repository Structure

| Path | Contents |
| --- | --- |
| [`include/mini_leveldb/`](include/mini_leveldb/) | Public C++20 headers (`mini_kv_store.h`, `options.h`, `mem_table.h`, `compaction.h`, `coding.h`, `crc32.h`, `db_format.h`) |
| [`src/`](src/) | Engine core (`mini_kv_store.cpp`), PMR skip-list (`mem_table.cpp`), Leveled & Size-Tiered compaction (`compaction.cpp`) |
| [`tests/`](tests/) | Unit, integration, and 220× `SIGKILL` stress tests (`unit_tests.cpp`, `engine_tests.cpp`, `stress_tests.cpp`) |
| [`bench/`](bench/) | Throughput, `p50`/`p99` latency, WA/SA, and Zipfian benchmark suite (`mini_kv_bench.cpp`) |
| [`examples/`](examples/) | Minimal put/get/erase/reopen demo (`storage_demo.cpp`) |
| [`cmake/`](cmake/) | CMake package config template (`mini_leveldbConfig.cmake.in`) |
| [`docs/`](docs/) | Baseline CPU profiling captures (`flamegraph.svg`, `flamegraph.png`) |
| [`Engineering.md`](Engineering.md) | Architectural design, invariants, memory lifecycle, and bottleneck elimination details |
| [`test.md`](test.md) | Detailed unit, integration, sanitizer, and `SIGKILL` verification methodology |
| [`results.md`](results.md) | Complete baseline vs. optimized benchmarks and compaction trade-off measurements |
