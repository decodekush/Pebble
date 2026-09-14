# Performance & Benchmark Results (Before vs. After)

All measurements below were collected directly on Apple Silicon (`arm64-apple-darwin`, AppleClang 21.0.0, Release build) comparing the unmodified baseline (`d1e5169`) against the completed engine (`4d3c6b2` / `5745e05` with instrumented `mini_kv_bench`).

---

## 1. Executive Summary of Measured Gains

| Workload / Metric | Baseline (`d1e5169`) | Optimized Engine | Improvement |
| :--- | :--- | :--- | :--- |
| **1-Thread SST Read Throughput** (5k keys, 128B, Leveled) | `67,561 ops/s` | **`3,996,310 ops/s`** | **59.2× faster** |
| **4-Thread SST Read Throughput** (5k keys, 128B, Leveled) | `168,393 ops/s` | **`11,925,300 ops/s`** | **70.8× faster** |
| **1-Thread SST Read Throughput** (5k keys, 128B, Size-Tiered) | `65,995 ops/s` | **`4,344,350 ops/s`** | **65.8× faster** |
| **4-Thread SST Read Throughput** (5k keys, 128B, Size-Tiered) | `166,966 ops/s` | **`10,601,400 ops/s`** | **63.5× faster** |
| **8k-Op `read_heavy` Median Latency (`get_p50`)** | `15.625 us` (Lev) / `15.25 us` (ST) | **`0.500 us`** (Lev & ST) | **31.3× lower** |
| **8k-Op `read_heavy` Tail Latency (`get_p99`)** | `186.375 us` (Lev) / `180.208 us` (ST) | **`13.50 us`** (Lev) / **`1.75 us`** (ST) | **13.8× / 103× lower** |
| **20k Unique Keys Total Write (`put + close_drain`, Leveled)** | `12.425 s` (`close_drain=12.316 s`) | **`0.846 s`** (`close_drain=0.0034 s`) | **14.7× faster** |
| **20k Unique Keys Mixed Read (`20k hit + 20k miss`)** | `129,217 ops/s` (Lev) / `115,883 ops/s` (ST) | **`2,522,250 ops/s`** (Lev) / **`4,267,290 ops/s`** (ST) | **19.5× / 36.8× faster** |
| **Unbounded WAL Size on Crash (`~12k` ops without `close()`)** | `1,805,784 B` (grows indefinitely) | Bounded to active segment(s); flushed WALs deleted | **Bounded $O(\text{MemTable})$** |

---

## 2. Apples-to-Apples Benchmark: Default 4 KB MemTable (`mini_kv_bench`)

### 2.1 `8,000` Ops, `1,000` Keys, `64 B` Values (`--memtable-kb 4`)

| Strategy | Scenario | Baseline Throughput | Optimized Throughput | Baseline `get_p50 / p99` (us) | Optimized `get_p50 / p99` (us) | `close_drain` | `sst_wa` | `space_amp` |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **Leveled** | `write_heavy` | `198,357 ops/s` * | `37,634 ops/s` | `4.46 / 90.83` | `1.92 / 33.29` | `0.06 ms` | `6.78×` | `1.83×` |
| **Leveled** | `mixed` | `133,963 ops/s` | `114,061 ops/s` | `2.42 / 152.38` | `0.67 / 20.83` | `2.71 ms` | `6.25×` | `2.15×` |
| **Leveled** | `read_heavy` | `65,000 ops/s` | **`407,825 ops/s`** | `15.63 / 186.38` | **`0.50 / 13.50`** | `3.18 ms` | `5.08×` | `1.84×` |
| **Leveled** | `mixed_with_delete` | `176,503 ops/s` * | `83,008 ops/s` | `2.33 / 93.79` | `0.71 / 30.54` | `0.06 ms` | `6.56×` | `2.20×` |
| **Size-Tiered** | `write_heavy` | `243,252 ops/s` * | `61,020 ops/s` | `3.58 / 86.88` | `1.33 / 26.04` | `0.06 ms` | `3.83×` | `5.34×` |
| **Size-Tiered** | `mixed` | `77,309 ops/s` | **`165,913 ops/s`** | `2.63 / 242.21` | **`0.67 / 19.17`** | `0.91 ms` | `3.83×` | `3.28×` |
| **Size-Tiered** | `read_heavy` | `58,580 ops/s` | **`580,059 ops/s`** | `15.25 / 180.21` | **`0.50 / 1.75`** | `0.65 ms` | `3.39×` | `2.08×` |
| **Size-Tiered** | `mixed_with_delete` | `117,469 ops/s` | **`138,781 ops/s`** | `2.58 / 195.75` | **`0.75 / 21.38`** | `0.06 ms` | `4.15×` | `2.82×` |

> \* **Note on baseline `write_heavy`**: The baseline engine had **no backpressure**, so `write_heavy` pushed hundreds of frozen MemTables into `bg_queue_` and stopped the benchmark timer *before* `store.close()` drained the compaction backlog. At `50,000` ops (`5k` keys, `128 B`), the 8 baseline scenarios took **`39 s` total wall time** (`6.96 s` timed + **`~32 s` hidden inside `store.close()`**), whereas the optimized engine with backpressure completed all 8 `50k` scenarios including `close()` drain in **`~7.7 s` total** (`close_drain <= 3.2 ms` per scenario).

### 2.2 `50,000` Ops, `5,000` Keys, `128 B` Values (`--memtable-kb 4`)

| Strategy | Scenario | Baseline Throughput | Optimized Throughput | Baseline `get_p50 / p99` (us) | Optimized `get_p50 / p99` (us) | `sst_wa` | `space_amp` | `cache_hit` |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **Leveled** | `write_heavy` | `107,612 ops/s` * | `14,341 ops/s` | `24.42 / 259.04` | `17.21 / 39.58` | `13.15×` | `1.79×` | `28.63%` |
| **Leveled** | `mixed` | `48,797 ops/s` | `41,589 ops/s` | `18.96 / 164.50` | **`0.96 / 24.33`** | `11.71×` | `2.05×` | `80.03%` |
| **Leveled** | `read_heavy` | `41,213 ops/s` | **`131,360 ops/s`** | `15.08 / 120.58` | **`0.67 / 18.21`** | `9.19×` | `1.67×` | `95.14%` |
| **Leveled** | `mixed_with_delete` | `58,042 ops/s` | `37,672 ops/s` | `17.96 / 156.17` | **`1.08 / 24.63`** | `12.18×` | `2.36×` | `74.94%` |
| **Size-Tiered** | `write_heavy` | `125,287 ops/s` * | `40,644 ops/s` | `23.54 / 260.33` | **`2.04 / 23.29`** | `5.25×` | `3.25×` | `49.45%` |
| **Size-Tiered** | `mixed` | `46,820 ops/s` | **`107,397 ops/s`** | `19.88 / 303.50` | **`0.92 / 18.25`** | `5.05×` | `4.44×` | `92.31%` |
| **Size-Tiered** | `read_heavy` | `52,744 ops/s` | **`374,033 ops/s`** | `14.75 / 180.96` | **`0.67 / 4.96`** | `5.00×` | `2.00×` | `97.72%` |
| **Size-Tiered** | `mixed_with_delete` | `50,739 ops/s` | **`101,432 ops/s`** | `17.08 / 301.13` | **`1.00 / 19.25`** | `5.37×` | `1.46×` | `90.28%` |

---

## 3. Leveled vs. Size-Tiered Showdown (`100,000` Ops, `10,000` Keys, `128 B`)

Configured with realistic multi-level sizing (`--memtable-kb 64 --l1-max-kb 256 --target-sst-kb 64`):

### 3.1 Uniform Key Distribution

| Strategy | Scenario | Throughput | `put_p50 / p99` (us) | `get_p50 / p99` (us) | `sst_wa` | `total_wa` | `space_amp` | `cache_hit` | `compactions` |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **Leveled** | `write_heavy` | `137,187 ops/s` | `3.00 / 11.96` | `2.54 / 23.29` | `6.63×` | `7.77×` | **`1.37×`** | `24.25%` | `293` |
| **Size-Tiered** | `write_heavy` | **`259,129 ops/s`** | `2.75 / 8.83` | `1.63 / 17.75` | **`3.61×`** | **`4.76×`** | `2.29×` | `46.36%` | `96` |
| **Leveled** | `mixed` | `357,872 ops/s` | `3.08 / 30.29` | `0.88 / 11.54` | `5.82×` | `7.00×` | **`1.45×`** | `86.20%` | `119` |
| **Size-Tiered** | `mixed` | **`484,280 ops/s`** | `2.63 / 9.71` | `0.63 / 2.25` | **`3.29×`** | **`4.47×`** | `3.62×` | `93.31%` | `39` |
| **Leveled** | `read_heavy` | `845,915 ops/s` | `3.00 / 10.29` | `0.50 / 1.92` | `5.25×` | `6.40×` | **`1.37×`** | `96.97%` | `58` |
| **Size-Tiered** | `read_heavy` | **`1,007,740 ops/s`** | `2.58 / 8.33` | `0.50 / 1.46` | **`3.02×`** | **`4.17×`** | `2.04×` | `98.36%` | `17` |
| **Leveled** | `mixed_with_delete` | `380,785 ops/s` | `3.00 / 9.75` | `0.88 / 15.33` | `5.90×` | `7.11×` | **`1.40×`** | `81.05%` | `138` |
| **Size-Tiered** | `mixed_with_delete` | **`448,290 ops/s`** | `2.63 / 8.46` | `0.67 / 2.63` | **`3.52×`** | **`4.73×`** | `2.96×` | `91.19%` | `44` |

### 3.2 Zipfian Hot-Key Distribution (`--zipf`, $\theta = 0.99$)

| Strategy | Scenario | Throughput | `get_p50 / p99` (us) | `sst_wa` | `space_amp` | `cache_hit` |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: |
| **Leveled** | `write_heavy` | `192,079 ops/s` | `0.54 / 21.92` | `4.77×` | **`1.40×`** | `19.36%` |
| **Size-Tiered** | `write_heavy` | **`260,976 ops/s`** | `0.63 / 18.46` | **`2.59×`** | `1.69×` | `38.80%` |
| **Leveled** | `mixed` | `477,806 ops/s` | `0.38 / 2.75` | `4.22×` | **`1.39×`** | `84.66%` |
| **Size-Tiered** | `mixed` | **`509,501 ops/s`** | `0.38 / 2.17` | **`2.64×`** | `2.23×` | `91.45%` |
| **Leveled** | `read_heavy` | `1,085,340 ops/s` | `0.33 / 1.71` | `4.13×` | **`1.35×`** | `96.34%` |
| **Size-Tiered** | `read_heavy` | **`1,194,050 ops/s`** | `0.33 / 1.33` | **`2.66×`** | `1.63×` | `97.79%` |
| **Leveled** | `mixed_with_delete` | `375,266 ops/s` | `0.38 / 5.38` | `4.12×` | **`1.62×`** | `80.64%` |
| **Size-Tiered** | `mixed_with_delete` | **`448,620 ops/s`** | `0.38 / 2.33` | **`2.75×`** | `2.15×` | `88.75%` |

**Trade-Off Summary**:
* **Size-Tiered** delivers **1.89× higher `write_heavy` throughput** (`259k` vs `137k ops/s`) and **1.74×–1.84× lower SST write amplification** (`3.02×–3.61×` vs `5.25×–6.63×`).
* **Leveled** cuts **space amplification by 1.49×–2.50×** (`1.37×–1.45×` vs `2.04×–3.62×`) by continuously deduplicating keys across bounded non-overlapping runs, and bounds worst-case point-lookup fanout to 1 SSTable per level `L1..L6`.

---

## 4. Multi-Threaded Scaling & Durability Cost

### 4.1 Pure SST Read Scaling (`5,000` keys, `128 B`, `4 KB` MemTable)

| Strategy | Threads | Baseline | Commit 3 (Unstriped) | Final (16-Stripe `SuperVersion` + `HotStatStripe`) | Total Speedup |
| :--- | :---: | ---: | ---: | ---: | :---: |
| **Leveled** | 1 | `67,561 ops/s` | `3,160,490 ops/s` | **`3,996,310 ops/s`** | **59.2×** |
| **Leveled** | 4 | `168,393 ops/s` | `3,047,320 ops/s` | **`11,925,300 ops/s`** | **70.8×** |
| **Leveled** | 8 | — | — | `9,422,230 ops/s` | — |
| **Size-Tiered** | 1 | `65,995 ops/s` | `3,704,820 ops/s` | **`4,344,350 ops/s`** | **65.8×** |
| **Size-Tiered** | 4 | `166,966 ops/s` | `3,285,050 ops/s` | **`10,601,400 ops/s`** | **63.5×** |
| **Size-Tiered** | 8 | — | — | `8,137,140 ops/s` | — |

### 4.2 Concurrent 90% Read / 10% Write Scaling (`200k` ops, `64 KB` MemTable)

| Threads | Leveled Throughput (`get_p50 / p99`) | Size-Tiered Throughput (`get_p50 / p99`) |
| :---: | :--- | :--- |
| **1** | `942,992 ops/s` (`0.46 / 2.00 us`) | `1,035,850 ops/s` (`0.46 / 1.42 us`) |
| **4** | `903,818 ops/s` (`0.54 / 3.63 us`) | `1,467,980 ops/s` (`0.54 / 2.04 us`) |
| **8** | **`1,269,640 ops/s`** (`0.58 / 2.79 us`) | **`1,475,570 ops/s`** (`0.54 / 1.96 us`) |

### 4.3 WAL Durability Mode (`2,000` ops, 90% write, `64 KB` MemTable)

| Sync Policy | Leveled Throughput (`put_p50 / p99`) | Size-Tiered Throughput (`put_p50 / p99`) |
| :--- | :--- | :--- |
| **`SyncMode::kFlushOnly`** (POSIX `write()` to OS page cache; survives `kill -9`) | `353,873 ops/s` (`2.38 / 5.92 us`) | `364,072 ops/s` (`2.29 / 6.25 us`) |
| **`SyncMode::kFsync`** (`::write()` + `::fsync()` per op + `MANIFEST`/`SST`/dir sync) | `38,642 ops/s` (`27.13 / 47.04 us`) | `37,468 ops/s` (`27.00 / 62.17 us`) |
