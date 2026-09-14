# Engineering Design & Architecture Audit

This document records the first-principles systems audit of the initial Mini-LevelDB codebase, the bottlenecks and correctness gaps uncovered under stress testing, and the architectural upgrades implemented to complete the LSM-Tree storage engine.

---

## 1. Initial Codebase Audit (What Existed vs. What Was Incomplete)

Before optimization, the repository compiled and passed 16 basic `engine.*` tests, but exhibited fundamental completeness, durability, correctness, and scalability gaps against a production LSM-Tree architecture:

| Subsystem | Initial State (`d1e5169`) | Engineering Diagnosis & Gaps |
| :--- | :--- | :--- |
| **Compaction** | `LeveledCompaction` merged all of `L0` + all of `L1` into a **single monolithic L1 SSTable** on every 4 flushes; `L2`–`L6` were unused (`levels_(7)` dead weight). | $O(N^2)$ cumulative write amplification on growing datasets; `20,000` unique keys spent `12.32 s` draining compaction after `0.11 s` of writes. `SizeTieredCompaction` had zero CTest coverage and resized `levels_` past `num_levels` on deep tiers. |
| **WAL & Durability** | Single unrotated `wal.log` truncated only in `close()`; 6 separate `std::ofstream::write` calls + `.flush()` (no `fsync()`, no CRC32); `std::filesystem::current_path()` hardcoded to CWD. | Crashes (`kill -9`) left `wal.log` growing unboundedly (`3.05 MB` after 20k overwrites on 2k keys), replaying obsolete history on recovery; bit-flips or partial tail zeros could silently decode as valid empty-key records; no `fsync` durability mode; impossible to open two isolated DB instances in one process. |
| **Metadata & Memory Reclamation** | `index_cache_` and `bloom_cache_` (`std::unordered_map`) never erased compacted SSTable IDs; `load_manifest_and_rebuild_cache()` scanned every SST record sequentially on reopen to recover `current_seq_`. | Unbounded memory leak across compactions; $O(\text{total DB bytes})$ startup latency instead of $O(\text{num SSTs})$. |
| **Read Path** | `search_in_sstable()` formatted `"000001.sst"` via `std::ostringstream`, opened `std::ifstream`, `seekg(-16, end)`, and read the footer on **every single `get()`** even on a 100% LRU block cache hit. `may_exist_in_sst()` heap-allocated `std::vector<uint32_t>` on every probe. `lru_cache::fetch_block()` lacked a post-I/O duplicate-insert check. | Single-thread read throughput capped at `~67.6k ops/s` (`get_p50 = 15.6 us`); concurrent misses on the same block could orphan nodes in `lru_queue_` while shrinking `block_map_`. |
| **Multi-Thread Scaling** | Readers contended on `lifecycle_mutex_`, `rw_mutex` (held across WAL I/O during `put()`), `bg_mutex_`, `manifest_mutex_`, `cache_mutex_`, a single `lru_cache::mtx_`, and shared `AtomicStats` cache lines. | 4-thread reads scaled poorly (`168k ops/s` baseline; even after `TableMeta`+`Version`, 4 threads plateaued at `3.05M ops/s` vs `3.16M ops/s` 1T until striped `SuperVersion` & `HotStatStripe` unlocked `11.93M ops/s`). |
| **MemTable** | `internal_put()` allocated `std::pmr::vector<Node*> update` from the monotonic `arena_` on every write (leaking 128 B/put until flush); `std::random_device{}()` opened entropy source per 4 KB MemTable; `rw_mutex` blocked reads during writes. | Unnecessary arena memory bloat, per-MemTable entropy syscalls, and reader blocking during WAL appends. |
| **Backpressure** | Unbounded `bg_queue_`. | Burst writes queued hundreds of frozen MemTables in RAM (`0.11 s` `put()` hiding `12.32 s` compaction debt inside `close()`). |
| **Testing & CI/CD** | 16 coarse integration tests; no unit tests, no `SizeTiered` tests, only 2 `std::_Exit(0)` crash checks (not `kill -9`), no benchmark WA/SA instrumentation, no GitHub Actions CI. | Incomplete verification of memory safety, race freedom, durability under `SIGKILL`, and compaction tradeoffs. |

---

## 2. First-Principles Systems Architecture Implemented

### 2.1 Lock-Free-Read, Arena-Backed Skip-List MemTable (`mem_table`)
* **Contiguous Arena Layout (`mem_table::Node`)**: Replaced two separate `std::pmr::vector` control blocks per node with raw arena-allocated `payload_data` and `std::atomic<Node*>* forward` arrays, plus an adaptive arena hint (`clamp(2 * threshold, 16KB, 4MB)`). Eliminated the `std::pmr::vector<Node*> update` arena leak by using a fixed stack `std::array<Node*, 16>`.
* **Fast PRNG**: Replaced per-MemTable `std::random_device{}` calls with an atomic-counter-seeded `splitmix64` + `xorshift64*` generator (`1/4` branching via `& 0x3`).
* **Concurrent Read Correctness (`acquire`/`release`)**: Writes remain serialized externally via `write_mutex_`, linking new nodes **bottom-up (`level 0` to `new_level`)** with `memory_order_release` after payload construction, then publishing `current_level_` last.
  * *Critical bug caught by `unit.memtable_lockfree_reads`*: Re-loading `current->forward[0]` after breaking out of the level-0 loop could pick up a freshly inserted smaller key instead of the already-observed candidate `next`, causing spurious `kNotFound` under concurrent inserts (`idx=4, w=34`). Inspecting the loaded `next` pointer directly inside the level-0 traversal loop fixed the linearizability gap (verified across `100x` stress runs and TSan).

### 2.2 Segmented, CRC32-Protected Write-Ahead Log (`wal_XXXXXX.log`)
* **Format & Framing**: Each segment starts with an 8-byte header (`"MWAL"` + `uint32_t version=2`). Each mutation serializes into a reusable scratch buffer `[crc32(4B)][type(1B)][seq(8B)][klen(4B)][key][vlen(4B)][value]` and issues **one POSIX `::write()`** syscall (`write_all_fd` handling `EINTR`/short writes), optionally followed by `::fsync()` when `SyncMode::kFsync` is enabled.
* **WAL Rotation & Bounded Crash Recovery**: Rotating the active MemTable atomically opens `wal_<next_id>.log`. The old WAL segment is unlinked **strictly after** the background thread flushes that MemTable to L0, `fsync`s the SSTable (under `kFsync`), writes `MANIFEST.tmp` (persisting `max_flushed_wal_id`), `fsync`s `MANIFEST.tmp`, atomically `rename()`s over `MANIFEST`, and `fsync`s the DB directory.
* **Crash Invariants**: Any crash (`kill -9` or power loss) before `rename()` leaves all unflushed WAL segments intact; recovery replays segments with `id > max_flushed_wal_id` in order, verifying CRC32 per record and truncating partial/corrupted tails cleanly. Legacy `wal.log` fixtures remain supported for backward compatibility.

### 2.3 Multi-Level Leveled vs. Size-Tiered Compaction & `Version` Refcounting
* **Immutable `TableMeta` & Refcounted `Version`**: Each SSTable owns an immutable `TableMeta` (`sst_id`, `file_size`, `data_end`, `max_seq`, `min_key`, `max_key`, `sparse_index`, `bloom_filter`, `file_path`, `atomic<bool> obsolete`). When compaction retires SSTables, `publish_version_locked` swaps `current_version_`, marks retired tables `obsolete = true`, and drops the old `Version`; `~TableMeta()` unlinks the `.sst` file as soon as the last concurrent reader releases its reference, eliminating the metadata memory leak while keeping concurrent reads lock-free of compaction.
* **Multi-Level `LeveledCompaction` (`L0`–`L6`)**:
  * **L0 -> L1**: Triggers at `l0_compaction_trigger` (default 4). Computes the union `[range_min, range_max]` of L0 files, selects **only overlapping L1 files**, and splits compacted output into bounded SSTables (`target_sst_file_size`).
  * **$L_i \to L_{i+1}$ ($i \ge 1$)**: Computes score $\text{bytes}(L_i) / (M_1 \cdot \text{multiplier}^{i-1})$ and compacts the highest-scoring level above `1.0`. Victim selection picks the SSTable minimizing overlapping bytes in $L_{i+1}$ (with round-robin tie-breaking); zero-overlap files with overlapping deeper ranges perform a zero-I/O trivial move.
  * **Tombstone Safety**: Tombstones are dropped (`drop_tombstones = true`) **only** if no file in $L_{\ge \text{target}+1}$ overlaps the merged key range.
* **Bounded `SizeTieredCompaction`**: Merges `size_tiered_trigger` (default 4) same-tier runs into 1 consolidated run in $L_{\text{src}+1}$ (or compacts in place at `L6` to keep level counts bounded at `num_levels`), dropping tombstones only when deeper levels are empty.
* **Write Backpressure**: `maybe_wait_for_backpressure_locked()` stalls writers when `bg_queue_.size() >= max_immutable_memtables` (4) or L0 reaches `l0_stop_writes_trigger` (12), bounding memory usage and read fanout.

### 2.4 Point-Query Read Pipeline & Concurrency Scaling
* **16-Stripe `SuperVersion` & `HotStatStripe`**: `active`, `immutables`, `version`, and `closed` are bundled into an immutable `SuperVersion` replicated across 16 cache-line-aligned (`alignas(64)`) `ReaderStripe` slots. Readers lock only their thread-local stripe's `shared_mutex` and update counters in their own `alignas(64)` `HotStatStripe`, completely eliminating cross-core atomic bouncing during multi-threaded reads.
* **Key-Range Pruning + Optimal-$k$ Double-Hashing Bloom Filter**: Queries first check `[meta->min_key, meta->max_key]` in $O(1)$ (and binary search sorted `L1..L6` in Leveled mode), then evaluate $k = \text{round}(0.693 \cdot \text{bits\_per\_key})$ probes (`k = 7` at `10 bpk`, `~0.65%`–`0.82%` FP rate) using single-pass 64-bit mixing $(h_1 + i \cdot h_2) \bmod m$ with zero heap allocations.
* **SST v3 Block Restart Index + Sharded LRU + `pread()` FD Cache**:
  * Shared `SstBlockBuilder` writes data blocks with `uint32_t` restart offsets every `block_restart_interval` (8) distinct keys; `search_in_sstable_meta()` binary-searches restarts before comparing at most 8 keys without decoding non-matching values.
  * `ShardedBlockCache` splits the byte budget across 16 mutex-guarded LRU shards (eliminating global lock contention and fixing concurrent duplicate-insert phantom nodes).
  * `FdCache` caches up to 128 open read-only file descriptors using stateless `::pread()`, avoiding per-miss `open()`/`lseek()`/`close()` syscalls.
* **O(num_SSTs) Startup**: `MANIFEST` v2 trailing metadata persists `max_seq`, `max_flushed_wal_id`, and `next_wal_id`, while SST v3 footer/meta block stores `[min_key, max_key, max_seq]`, avoiding full-SST sequential scans on reopen (retaining v1/v2 backward compatibility).
