# Verification & Testing Methodology

Testing was executed in three progressive tiers—**Unit**, **Integration**, and **Stress / Fault-Injection**—and validated across three compiler/sanitizer configurations: **Release (`-O2`/`-O3`)**, **AddressSanitizer + UndefinedBehaviorSanitizer (`ASan+UBSan`)**, and **ThreadSanitizer (`TSan`)**.

---

## 1. Test Pyramid Overview (33 CTest Targets)

| Tier | Binary | Cases | Label | Focus |
| :--- | :--- | :---: | :--- | :--- |
| **Unit** | `mini_leveldb_unit_tests` | 7 | `unit` | Binary codec, IEEE CRC32, skip-list ordering & arena accounting, lock-free reads, Bloom FP/FN rates, SST block restarts, sharded LRU eviction |
| **Integration** | `mini_leveldb_tests` | 23 | `integration` (14) + core engine (9) | End-to-end KV semantics, tombstones, version precedence, WAL replay/truncation/CRC corruption/rotation, multi-level Leveled & Size-Tiered compaction, SST reclamation, `db_dir` isolation, `io_failure`, `SyncMode::kFsync`, `EngineStats` |
| **Stress & Fault Injection** | `mini_leveldb_stress_tests` | 3 | `stress` | Concurrent multi-writer/multi-reader R/W stress (Leveled & Size-Tiered) + **220 real `SIGKILL` (`kill -9`) fault injections** across evolving DB lineages |

---

## 2. Unit Test Suite (`tests/unit_tests.cpp`)

1. **`unit.coding_roundtrip`**: Fixed-width `bit_cast` serialization (`uint8_t`/`uint32_t`/`uint64_t`) and stream slice/buffer roundtrips preserving embedded `\0` bytes.
2. **`unit.crc32_vectors`**: Verifies standard IEEE 802.3 vector (`crc32("123456789") == 0xCBF43926`), incremental chaining, and exhaustive single-bit flip detection across every bit position.
3. **`unit.memtable_ordering_versions`**: Validates lexicographical key ordering, empty/binary keys, descending sequence precedence for duplicate keys, tombstones, iterator order, and bounded `arena_` usage (`< 150 KB` for 1,000 inserts after fixing the `update`-vector leak).
4. **`unit.memtable_lockfree_reads`**: 1 writer inserting 2,000 sequential keys while 4 concurrent readers hammer `mem_table::get()` lock-free. (Also stress-verified across `100` consecutive repetitions in Release and under `TSan` — this test directly uncovered and verified the fix for the level-0 candidate re-load race.)
5. **`unit.bloom_filter_rates`**: Inserts 5,000 zero-padded keys (`present_00000`..`present_04999`), verifies `0` false negatives, and probes 9,000 disjoint keys strictly inside `[min_key, max_key]` so queries bypass range pruning and exercise the Bloom filter directly (`99.35%` rejection observed at `10 bpk`, `k = 7`).
6. **`unit.sst_block_restarts`**: Writes 400 sorted keys with `block_size = 512` and `block_restart_interval = 4`, reopens, and validates restart binary search for present and intermediate missing keys.
7. **`unit.block_cache_eviction`**: Uses a tight `16 KB` sharded cache across 500 keys (`200 B` values), confirming eviction on scan, `cache_misses > 0`, and subsequent `cache_hits` on hot keys without corrupting LRU state.

---

## 3. Integration Test Suite (`tests/engine_tests.cpp`)

* **Core Semantics (`crud`, `tombstone`, `multiple_versions`, `empty_key`, `all_deleted`, `reopen`, `reopen_versions`, `memtable_flush`, `compaction`)**: Tests puts/updates/binary keys/deletes across MemTable, L0, and L1, including backward compatibility with externally constructed v1 SSTs (`legacy_duplicate_index`).
* **WAL & Crash Durability (`wal_replay`, `truncated_wal`, `wal_crc_corruption`, `wal_rotation`, `crash_recovery`, `flush_crash_recovery`, `io_failure`)**:
  * `wal_replay`: Verifies legacy `wal.log` replay compatibility.
  * `truncated_wal`: Truncates a segmented `wal_000001.log` at **every byte offset** (`1 .. record_size - 1`), verifying partial bytes are trimmed cleanly while intact prefixes survive and new writes persist.
  * `wal_crc_corruption`: Flips a payload bit inside a complete WAL record and verifies CRC32 rejects the corrupted record and truncates cleanly.
  * `wal_rotation`: Triggers 6 flushes without calling `close()` and verifies flushed WAL segments are garbage-collected (`<= 2` active WAL segments remain on disk).
  * `io_failure`: Blocks `MANIFEST.tmp` creation by pre-creating a directory with that name, confirming `close()` propagates the error without deleting WAL segments and subsequent reopen recovers 100% of writes.
* **Compaction & Isolation (`leveled_multilevel`, `size_tiered_compaction`, `obsolete_sst_reclaim`, `concurrent_compaction`, `concurrent_close`, `db_dir_isolation`, `options_and_stats`)**:
  * `leveled_multilevel`: Triggers `L0 -> L1 -> L2+` compaction with overwrites and deletes across levels, verifying deeper-level tombstone retention and exact oracle parity on reopen.
  * `size_tiered_compaction`: Exercises multi-round Size-Tiered overwrites, deletes, and level capping at `num_levels = 7` against a `std::map` oracle.
  * `obsolete_sst_reclaim`: Verifies `.sst` count on disk matches `sum(level_file_counts)` after 20 flushes and compactions (zero orphaned files).
  * `db_dir_isolation`: Runs two independent `mini_kv_store` instances concurrently in separate `db_dir` paths (including `SyncMode::kFsync`) without mutating process working directory.

---

## 4. Stress & 220x `kill -9` Fault-Injection Suite (`tests/stress_tests.cpp`)

1. **`stress.concurrent_rw_leveled` & `stress.concurrent_rw_size_tiered`**:
   * 2 concurrent writer/deleter threads execute 12,000 mutations (`6,000` ops each across 1,200 keys) triggering frequent MemTable swaps, backpressure stalls, and background multi-level compactions while 4 concurrent reader threads continuously verify 100 read-only sentinel keys and validate active key integrity. After `flush()`, `close()`, and reopen, all 1,300 keys are verified against the deterministic writer oracle.
2. **`stress.kill9_220_injections`**:
   * Executes **22 independent evolving DB lineages × 10 consecutive `SIGKILL` crashes each = 220 real `kill(pid, SIGKILL)` injections** covering both `CompactionType::kLeveled` (110 crashes) and `CompactionType::kSizeTiered` (110 crashes), and both `SyncMode::kFlushOnly` (200 crashes) and `SyncMode::kFsync` (20 crashes).
   * **Pipe-Oracle Protocol**: The parent spawns an isolated child process via `fork()` + `execv()` (avoiding multi-threaded `fork()` hazards under TSan/ASan) with a POSIX pipe. After each `put()` / `erase()` returns, the child writes its `uint32_t op_idx` to the pipe. Once a randomized target operation count (`8`–`160` ops, crossing active WAL appends, rotations, L0 flushes, and compactions) is reached, the parent sends `SIGKILL`, waits (`waitpid` confirming `WIFSIGNALED(status) && WTERMSIG(status) == SIGKILL`), drains any buffered acks, reopens the DB, and verifies **every acknowledged key** against the cumulative oracle (allowing at most the single in-flight operation `last_acked + 1` to be pre- or post-state, never corrupted).

---

## 5. Executed Test Results & CI/CD

All 33 tests were executed after the final engine code edit (`5745e05`) across all three build profiles on AppleClang 21.0.0 (`arm64`):

| Configuration | Build Flags | Result | Total Wall Time |
| :--- | :--- | :---: | :---: |
| **Release** | `-DCMAKE_BUILD_TYPE=Release` | **33 / 33 Passed** (unit: 0.40s, integration: 0.39s, stress: 3.16s) | **4.03 s** |
| **ASan + UBSan** | `-DMINI_LEVELDB_SANITIZERS=ON` (`-fsanitize=address,undefined`) | **33 / 33 Passed** (unit: 1.20s, integration: 0.87s, stress: 12.15s) | **15.10 s** |
| **ThreadSanitizer** | `-DMINI_LEVELDB_TSAN=ON` (`-fsanitize=thread`) | **33 / 33 Passed** (unit: 1.22s, integration: 3.97s, stress: 14.69s) | **20.65 s** |

* `.github/workflows/ci.yml` automates this exact matrix (`gcc-release`, `clang-asan-ubsan`, `clang-tsan`) on `ubuntu-24.04` across `unit`, `integration`, `stress`, `mini_kv_bench --correctness`, and `mini_leveldb_demo`.
