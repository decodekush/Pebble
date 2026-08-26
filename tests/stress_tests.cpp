#include "mini_leveldb/mini_kv_store.h"

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <functional>
#include <iostream>
#include <map>
#include <random>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#ifndef _WIN32
#include <signal.h>
#include <sys/wait.h>
#include <unistd.h>
#endif

namespace fs = std::filesystem;
static int assertions = 0;
static fs::path executable;

static void require(bool condition, const std::string& message)
{
    ++assertions;
    if (!condition) throw std::runtime_error(message);
}

class temporary_directory
{
    fs::path path_;

public:
    temporary_directory()
    {
        const auto seed = std::chrono::steady_clock::now().time_since_epoch().count();
        for (int i = 0; i < 100; ++i)
        {
            path_ = fs::temp_directory_path() / ("mini-leveldb-stress-" + std::to_string(seed) + "-" + std::to_string(i));
            if (fs::create_directory(path_)) return;
        }
        throw std::runtime_error("cannot create isolated stress directory");
    }
    ~temporary_directory()
    {
        std::error_code ignored;
        fs::remove_all(path_, ignored);
    }
    [[nodiscard]] const fs::path& path() const noexcept { return path_; }
};

struct DeterministicOp
{
    bool is_erase = false;
    uint32_t key_idx = 0;
    std::string key;
    std::string value;
};

static DeterministicOp make_op(uint64_t seed, uint32_t op_idx)
{
    uint64_t x = seed ^ (static_cast<uint64_t>(op_idx) * 0x9E3779B97F4A7C15ULL);
    x = (x ^ (x >> 30U)) * 0xBF58476D1CE4E5B9ULL;
    x = (x ^ (x >> 27U)) * 0x94D049BB133111EBULL;
    x ^= (x >> 31U);

    DeterministicOp op;
    op.key_idx = static_cast<uint32_t>(x % 180ULL);
    op.key = "k9_" + std::to_string(op.key_idx);
    op.is_erase = ((x >> 16U) % 5ULL == 0ULL);
    if (!op.is_erase)
    {
        const size_t val_len = 64 + static_cast<size_t>((x >> 24U) % 512ULL);
        op.value.assign(val_len, static_cast<char>('a' + (x % 26ULL)));
        op.value += "_" + std::to_string(seed) + "_" + std::to_string(op_idx);
    }
    return op;
}

static Options make_kill9_options(const fs::path& dir, CompactionType ctype, SyncMode sync)
{
    Options opts;
    opts.db_dir = dir;
    opts.compaction_type = ctype;
    opts.memtable_size_threshold = 4096; // Frequent WAL rotations & flushes
    opts.max_immutable_memtables = 4;
    opts.l0_compaction_trigger = 4;
    opts.l0_stop_writes_trigger = 12;
    opts.l1_max_bytes = 12288;
    opts.level_size_multiplier = 2;
    opts.target_sst_file_size = 4096;
    opts.wal_sync = sync;
    return opts;
}

#ifndef _WIN32
static int kill9_worker_main(int argc, char** argv)
{
    if (argc != 7) return 2;
    const fs::path dir = argv[2];
    const CompactionType ctype = (std::stoi(argv[3]) == 0) ? CompactionType::kLeveled : CompactionType::kSizeTiered;
    const uint64_t seed = std::stoull(argv[4]);
    const int pipe_fd = std::stoi(argv[5]);
    const SyncMode sync = (std::stoi(argv[6]) == 1) ? SyncMode::kFsync : SyncMode::kFlushOnly;

    mini_kv_store store(make_kill9_options(dir, ctype, sync));
    for (uint32_t op_idx = 0; op_idx < 50000; ++op_idx)
    {
        const auto op = make_op(seed, op_idx);
        if (op.is_erase)
        {
            store.erase(op.key);
        }
        else
        {
            store.put(op.key, op.value);
        }
        const ssize_t n = ::write(pipe_fd, &op_idx, sizeof(op_idx));
        if (n != sizeof(op_idx)) break;
    }
    return 0;
}

static void kill9_220_injections()
{
    temporary_directory root;
    int total_injections = 0;

    // 22 independent DB lineages x 10 consecutive SIGKILL crashes each = 220 real kill -9 injections
    // Covering both Leveled and Size-Tiered compaction + both kFlushOnly and kFsync sync modes.
    for (int lineage = 0; lineage < 22; ++lineage)
    {
        const fs::path db_dir = root.path() / ("lineage_" + std::to_string(lineage));
        const CompactionType ctype = (lineage % 2 == 0) ? CompactionType::kLeveled : CompactionType::kSizeTiered;
        const SyncMode sync = (lineage >= 20) ? SyncMode::kFsync : SyncMode::kFlushOnly;

        std::map<std::string, std::string> oracle;

        for (int crash_num = 0; crash_num < 10; ++crash_num)
        {
            const uint64_t seed = static_cast<uint64_t>(lineage) * 1000ULL + static_cast<uint64_t>(crash_num) + 1ULL;
            const uint32_t kill_after_ops = (sync == SyncMode::kFsync)
                                                ? (8U + static_cast<uint32_t>((seed * 13ULL) % 20ULL))
                                                : (20U + static_cast<uint32_t>((seed * 37ULL) % 140ULL));

            int pipefd[2];
            require(::pipe(pipefd) == 0, "pipe creation");

            const pid_t pid = ::fork();
            require(pid >= 0, "fork child");
            if (pid == 0)
            {
                ::close(pipefd[0]);
                const std::string ctype_str = (ctype == CompactionType::kLeveled) ? "0" : "1";
                const std::string seed_str = std::to_string(seed);
                const std::string fd_str = std::to_string(pipefd[1]);
                const std::string sync_str = (sync == SyncMode::kFsync) ? "1" : "0";
                const char* args[] = {
                    executable.c_str(),
                    "_kill9_worker",
                    db_dir.c_str(),
                    ctype_str.c_str(),
                    seed_str.c_str(),
                    fd_str.c_str(),
                    sync_str.c_str(),
                    nullptr};
                ::execv(executable.c_str(), const_cast<char* const*>(args));
                ::_exit(127);
            }

            ::close(pipefd[1]);
            uint32_t ack_op = 0;
            uint32_t acked_count = 0;
            uint32_t last_acked = 0;
            bool have_acked = false;

            while (::read(pipefd[0], &ack_op, sizeof(ack_op)) == sizeof(ack_op))
            {
                last_acked = ack_op;
                have_acked = true;
                ++acked_count;
                if (acked_count >= kill_after_ops)
                {
                    ::kill(pid, SIGKILL);
                    break;
                }
            }

            // Drain any acks buffered in pipe before SIGKILL arrived
            while (::read(pipefd[0], &ack_op, sizeof(ack_op)) == sizeof(ack_op))
            {
                last_acked = ack_op;
                have_acked = true;
            }
            ::close(pipefd[0]);

            int status = 0;
            require(::waitpid(pid, &status, 0) == pid, "waitpid child");
            require(WIFSIGNALED(status) && WTERMSIG(status) == SIGKILL,
                    "child terminated specifically via SIGKILL (kill -9)");
            require(have_acked, "at least one operation acknowledged before SIGKILL");

            for (uint32_t i = 0; i <= last_acked; ++i)
            {
                const auto op = make_op(seed, i);
                if (op.is_erase) oracle.erase(op.key);
                else oracle[op.key] = op.value;
            }

            const auto inflight = make_op(seed, last_acked + 1);
            const std::string pre_inflight_val =
                oracle.contains(inflight.key) ? oracle.at(inflight.key) : std::string{};

            mini_kv_store recovered(make_kill9_options(db_dir, ctype, sync));
            for (uint32_t k = 0; k < 180; ++k)
            {
                const std::string key = "k9_" + std::to_string(k);
                const std::string got = recovered.get(key);
                if (key == inflight.key)
                {
                    const bool ok_inflight = (got == pre_inflight_val) || (got == inflight.value);
                    require(ok_inflight, "in-flight key after SIGKILL must be either pre or post op, never corrupt");
                    if (got.empty()) oracle.erase(key);
                    else oracle[key] = got;
                }
                else
                {
                    const std::string exp = oracle.contains(key) ? oracle.at(key) : std::string{};
                    require(got == exp, "committed key mismatch after SIGKILL lineage=" +
                                            std::to_string(lineage) + " crash=" + std::to_string(crash_num));
                }
            }
            recovered.close();
            ++total_injections;
        }
    }

    require(total_injections == 220, "executed all 220 kill -9 fault injections");
}
#endif

static void concurrent_rw_stress(CompactionType ctype)
{
    temporary_directory dir;
    Options opts;
    opts.db_dir = dir.path();
    opts.compaction_type = ctype;
    opts.memtable_size_threshold = 4096;
    opts.max_immutable_memtables = 4;
    opts.l0_compaction_trigger = 4;
    opts.l0_stop_writes_trigger = 12;
    opts.l1_max_bytes = 16384;
    opts.level_size_multiplier = 2;
    opts.target_sst_file_size = 4096;

    constexpr int kWriters = 2;
    constexpr int kReaders = 4;
    constexpr int kKeysPerWriter = 600;
    constexpr int kOpsPerWriter = 6000;

    std::vector<std::string> writer_expected(kWriters * kKeysPerWriter);
    std::atomic<bool> stop_readers{false};
    std::atomic<bool> read_error{false};
    std::atomic<uint64_t> total_reads{0};

    {
        mini_kv_store store(opts);

        // Pre-populate disjoint key ranges per writer so readers can check invariants cleanly
        for (int i = 0; i < kWriters * kKeysPerWriter; ++i)
        {
            const std::string k = "cs_" + std::to_string(i);
            const std::string v = "init_" + std::to_string(i) + "_" + std::string(64, 'a');
            store.put(k, v);
            writer_expected[i] = v;
        }
        // Stable read-only sentinel keys checked continuously by readers during heavy compaction
        for (int i = 0; i < 100; ++i)
        {
            store.put("sentinel_" + std::to_string(i), "stable_val_" + std::to_string(i));
        }

        std::vector<std::thread> readers;
        for (int r = 0; r < kReaders; ++r)
        {
            readers.emplace_back([&, r] {
                std::mt19937 rng(1000U + static_cast<uint32_t>(r));
                std::uniform_int_distribution<int> sdist(0, 99);
                std::uniform_int_distribution<int> wdist(0, kWriters * kKeysPerWriter - 1);
                while (!stop_readers.load(std::memory_order_acquire))
                {
                    const int s = sdist(rng);
                    if (store.get("sentinel_" + std::to_string(s)) != "stable_val_" + std::to_string(s))
                    {
                        read_error.store(true, std::memory_order_release);
                    }
                    // Also read actively mutated keys (never throw or corrupt)
                    const auto v = store.get("cs_" + std::to_string(wdist(rng)));
                    if (!v.empty() && !v.starts_with("init_") && !v.starts_with("mut_"))
                    {
                        read_error.store(true, std::memory_order_release);
                    }
                    total_reads.fetch_add(1, std::memory_order_relaxed);
                }
            });
        }

        std::vector<std::thread> writers;
        for (int w = 0; w < kWriters; ++w)
        {
            writers.emplace_back([&, w] {
                std::mt19937 rng(777U + static_cast<uint32_t>(w));
                for (int op = 0; op < kOpsPerWriter; ++op)
                {
                    const int key_id = w * kKeysPerWriter + static_cast<int>(rng() % kKeysPerWriter);
                    const std::string k = "cs_" + std::to_string(key_id);
                    if (op % 7 == 0)
                    {
                        store.erase(k);
                        writer_expected[key_id].clear();
                    }
                    else
                    {
                        const std::string v = "mut_" + std::to_string(w) + "_" + std::to_string(op) +
                                              "_" + std::string(80, static_cast<char>('a' + (op % 26)));
                        store.put(k, v);
                        writer_expected[key_id] = v;
                    }
                }
            });
        }

        for (auto& th : writers) th.join();
        stop_readers.store(true, std::memory_order_release);
        for (auto& th : readers) th.join();

        require(!read_error.load(), "no corrupted or missing sentinel values under concurrent R/W stress");
        require(total_reads.load() > 1000, "concurrent readers executed thousands of probes");

        store.flush();
        const auto stats = store.get_stats();
        require(stats.flushes_completed > 10, "stress test triggered >10 flushes");
        require(stats.compactions_completed > 0, "stress test triggered compactions");
        store.close();
    }

    mini_kv_store reopened(opts);
    for (int i = 0; i < 100; ++i)
    {
        require(reopened.get("sentinel_" + std::to_string(i)) == "stable_val_" + std::to_string(i),
                "sentinel survives stress reopen");
    }
    for (int i = 0; i < kWriters * kKeysPerWriter; ++i)
    {
        require(reopened.get("cs_" + std::to_string(i)) == writer_expected[i],
                "mutated key matches final oracle after stress reopen");
    }
    reopened.close();
}

int main(int argc, char** argv)
{
    executable = fs::absolute(argv[0]);
#ifndef _WIN32
    if (argc >= 2 && std::string(argv[1]) == "_kill9_worker")
    {
        return kill9_worker_main(argc, argv);
    }
#endif

    const std::map<std::string, std::function<void()>> cases = {
        {"concurrent_rw_leveled", [] { concurrent_rw_stress(CompactionType::kLeveled); }},
        {"concurrent_rw_size_tiered", [] { concurrent_rw_stress(CompactionType::kSizeTiered); }},
#ifndef _WIN32
        {"kill9_220_injections", kill9_220_injections},
#endif
    };
    try
    {
        if (argc != 2 || !cases.contains(argv[1])) throw std::runtime_error("provide a registered stress test case");
        cases.at(argv[1])();
        std::cout << "ASSERTIONS=" << assertions << "\n";
        return 0;
    }
    catch (const std::exception& error)
    {
        std::cerr << "FAIL: " << error.what() << " (assertions=" << assertions << ")\n";
        return 1;
    }
}
