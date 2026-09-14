// bench/mini_kv_bench.cpp
// Engine benchmark: throughput, latency percentiles (P50/P95/P99),
// Write Amplification (WA), Space Amplification (SA), Cache Hit Rate, Bloom Reject Rate.
// Scenarios: write_heavy / mixed / read_heavy / mixed_with_delete
// Usage:
//   mini_kv_bench [--ops N] [--keys N] [--value-size N] [--seed N]
//                 [--read-ratio N] [--delete-ratio N] [--threads N]
//                 [--memtable-kb N] [--l1-max-kb N] [--target-sst-kb N] [--cache-mb N]
//                 [--sync none|flush|fsync] [--zipf] [--compaction leveled|size-tiered]
//                 [--compare] [--scenario NAME] [--correctness]

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cerrno>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <iomanip>
#include <iostream>
#include <limits>
#include <map>
#include <random>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "mini_leveldb/mini_kv_store.h"

using clock_type = std::chrono::steady_clock;
using us = std::chrono::duration<double, std::micro>;

class benchmark_directory
{
    std::filesystem::path path_;

public:
    benchmark_directory()
    {
        const auto seed = clock_type::now().time_since_epoch().count();
        for (int i = 0; i < 100; ++i)
        {
            path_ = std::filesystem::temp_directory_path() /
                    ("mini-leveldb-bench-" + std::to_string(seed) + "-" + std::to_string(i));
            if (std::filesystem::create_directory(path_)) return;
        }
        throw std::runtime_error("cannot create benchmark directory");
    }
    ~benchmark_directory()
    {
        std::error_code ignored;
        std::filesystem::remove_all(path_, ignored);
    }
    [[nodiscard]] const std::filesystem::path& path() const noexcept { return path_; }
};

struct Scenario
{
    CompactionType ctype;
    std::string name;
    int total_ops;
    int read_ratio;
    int delete_ratio;
    int key_count;
    int value_size;
    uint32_t seed;
    int threads;
    bool zipfian;
    Options base_opts;
};

struct ScenarioResult
{
    double throughput;
    double elapsed_s;
    double close_drain_s;
    int success;
    int fail;
    int mismatches;
    double put_p50, put_p95, put_p99;
    double get_p50, get_p95, get_p99;
    double del_p50, del_p95, del_p99;
    double sst_wa;
    double total_wa;
    double space_amp;
    double cache_hit_pct;
    double bloom_reject_pct;
    uint64_t compactions;
    uint64_t write_stalls;
    uint64_t live_sst_bytes;
};

static double percentile(std::vector<double>& v, double p)
{
    if (v.empty()) return 0.0;
    std::sort(v.begin(), v.end());
    const auto idx = static_cast<size_t>(
        std::min<double>(v.size() - 1, (p / 100.0) * (v.size() - 1)));
    return v[idx];
}

// Fast discrete Zipfian generator (rejection/inversion approximation for theta=0.99)
class ZipfGenerator
{
    int n_;
    double theta_;
    double alpha_;
    double zetan_;
    double eta_;

    static double zeta(int n, double theta)
    {
        double sum = 0.0;
        for (int i = 1; i <= n; ++i) sum += 1.0 / std::pow(static_cast<double>(i), theta);
        return sum;
    }

public:
    explicit ZipfGenerator(int n, double theta = 0.99)
        : n_(std::max(n, 1)),
          theta_(theta),
          alpha_(1.0 / (1.0 - theta_)),
          zetan_(zeta(n_, theta_)),
          eta_((1.0 - std::pow(2.0 / n_, 1.0 - theta_)) / (1.0 - zeta(2, theta_) / zetan_))
    {
    }

    int next(std::mt19937& rng) const
    {
        std::uniform_real_distribution<double> udist(0.0, 1.0);
        const double u = udist(rng);
        const double uz = u * zetan_;
        if (uz < 1.0) return 0;
        if (uz < 1.0 + std::pow(0.5, theta_)) return 1;
        return static_cast<int>(n_ * std::pow(eta_ * u - eta_ + 1.0, alpha_)) % n_;
    }
};

static bool correctness_check()
{
    benchmark_directory directory;
    std::cout << "[correctness] PUT->GET->DEL->GET cycle...\n";
    Options opts;
    opts.db_dir = directory.path();
    mini_kv_store store(opts);

    for (int i = 0; i < 200; ++i)
        store.put("ckey_" + std::to_string(i), "cval_" + std::to_string(i));

    int ok = 0, missing = 0;
    for (int i = 0; i < 200; ++i)
    {
        auto v = store.get("ckey_" + std::to_string(i));
        if (v == "cval_" + std::to_string(i)) ++ok;
        else ++missing;
    }
    std::cout << "[correctness] after PUT: found=" << ok
              << " missing=" << missing << "\n";

    for (int i = 0; i < 200; i += 2)
        store.erase("ckey_" + std::to_string(i));

    int tombstone = 0, alive = 0, wrong = 0;
    for (int i = 0; i < 200; ++i)
    {
        auto v = store.get("ckey_" + std::to_string(i));
        if (i % 2 == 0)
        {
            if (v.empty()) ++tombstone;
            else ++wrong;
        }
        else
        {
            if (v == "cval_" + std::to_string(i)) ++alive;
            else ++wrong;
        }
    }
    std::cout << "[correctness] after DELETE: tombstone=" << tombstone
              << " alive=" << alive << " wrong=" << wrong << "\n";
    std::cout << "[correctness] "
              << (missing == 0 && tombstone == 100 && alive == 100 && wrong == 0 ? "PASS" : "FAIL")
              << "\n";
    store.close();
    return missing == 0 && tombstone == 100 && alive == 100 && wrong == 0;
}

static ScenarioResult run_scenario(const Scenario& s)
{
    benchmark_directory directory;
    Options opts = s.base_opts;
    opts.db_dir = directory.path();
    opts.compaction_type = s.ctype;

    mini_kv_store store(opts);

    std::map<std::string, std::string> expected;
    std::vector<std::string> keys_vec;
    keys_vec.reserve(s.key_count);

    // Warm-up: pre-populate keys so reads/updates operate over populated levels
    for (int i = 0; i < s.key_count; ++i)
    {
        const auto key = "bench_key_" + std::to_string(i);
        const auto value = std::string(s.value_size, static_cast<char>('a' + (i % 26)));
        store.put(key, value);
        keys_vec.push_back(key);
        if (s.threads == 1) expected[key] = value;
    }

    std::unique_ptr<ZipfGenerator> zipf;
    if (s.zipfian) zipf = std::make_unique<ZipfGenerator>(s.key_count, 0.99);

    std::vector<double> put_lat, get_lat, del_lat;
    std::atomic<int> success{0}, fail{0}, mismatches{0};

    const auto g0 = clock_type::now();

    if (s.threads == 1)
    {
        std::mt19937 rng(s.seed);
        std::uniform_int_distribution<int> key_dist(0, s.key_count - 1);
        std::uniform_int_distribution<int> op_dist(1, 100);
        put_lat.reserve(s.total_ops);
        get_lat.reserve(s.total_ops);
        del_lat.reserve(s.total_ops);

        int suc = 0, fl = 0, mm = 0;
        for (int i = 0; i < s.total_ops; ++i)
        {
            const int kid = zipf ? zipf->next(rng) : key_dist(rng);
            const std::string& key = keys_vec[kid];
            const int roll = op_dist(rng);

            if (roll <= s.read_ratio)
            {
                auto t0 = clock_type::now();
                auto v = store.get(key);
                auto t1 = clock_type::now();
                get_lat.push_back(std::chrono::duration_cast<us>(t1 - t0).count());
                if (v.empty()) ++fl;
                else ++suc;
                const auto found = expected.find(key);
                if (v != (found == expected.end() ? std::string{} : found->second)) ++mm;
            }
            else if (s.delete_ratio > 0 && roll <= s.read_ratio + s.delete_ratio)
            {
                auto t0 = clock_type::now();
                store.erase(key);
                auto t1 = clock_type::now();
                del_lat.push_back(std::chrono::duration_cast<us>(t1 - t0).count());
                ++suc;
                expected.erase(key);
            }
            else
            {
                std::string v(s.value_size, static_cast<char>('a' + (i % 26)));
                auto t0 = clock_type::now();
                store.put(key, v);
                auto t1 = clock_type::now();
                put_lat.push_back(std::chrono::duration_cast<us>(t1 - t0).count());
                ++suc;
                expected[key] = v;
            }
        }
        success = suc;
        fail = fl;
        mismatches = mm;
    }
    else
    {
        struct ThreadLat
        {
            std::vector<double> puts, gets, dels;
        };
        std::vector<ThreadLat> tlat(static_cast<size_t>(s.threads));
        std::vector<std::thread> workers;
        const int per_thread = s.total_ops / s.threads;
        const int rem = s.total_ops % s.threads;

        for (int t = 0; t < s.threads; ++t)
        {
            const int n_ops = per_thread + (t < rem ? 1 : 0);
            workers.emplace_back([&, t, n_ops] {
                std::mt19937 rng(s.seed + static_cast<uint32_t>(t * 1337 + 1));
                std::uniform_int_distribution<int> key_dist(0, s.key_count - 1);
                std::uniform_int_distribution<int> op_dist(1, 100);
                auto& tl = tlat[static_cast<size_t>(t)];
                tl.puts.reserve(n_ops);
                tl.gets.reserve(n_ops);
                tl.dels.reserve(n_ops);

                int suc = 0, fl = 0;
                for (int i = 0; i < n_ops; ++i)
                {
                    const int kid = zipf ? zipf->next(rng) : key_dist(rng);
                    const std::string& key = keys_vec[kid];
                    const int roll = op_dist(rng);

                    if (roll <= s.read_ratio)
                    {
                        auto t0 = clock_type::now();
                        auto v = store.get(key);
                        auto t1 = clock_type::now();
                        tl.gets.push_back(std::chrono::duration_cast<us>(t1 - t0).count());
                        if (v.empty()) ++fl;
                        else ++suc;
                    }
                    else if (s.delete_ratio > 0 && roll <= s.read_ratio + s.delete_ratio)
                    {
                        auto t0 = clock_type::now();
                        store.erase(key);
                        auto t1 = clock_type::now();
                        tl.dels.push_back(std::chrono::duration_cast<us>(t1 - t0).count());
                        ++suc;
                    }
                    else
                    {
                        std::string v(s.value_size, static_cast<char>('a' + (i % 26)));
                        auto t0 = clock_type::now();
                        store.put(key, v);
                        auto t1 = clock_type::now();
                        tl.puts.push_back(std::chrono::duration_cast<us>(t1 - t0).count());
                        ++suc;
                    }
                }
                success.fetch_add(suc, std::memory_order_relaxed);
                fail.fetch_add(fl, std::memory_order_relaxed);
            });
        }
        for (auto& w : workers) w.join();
        for (auto& tl : tlat)
        {
            put_lat.insert(put_lat.end(), tl.puts.begin(), tl.puts.end());
            get_lat.insert(get_lat.end(), tl.gets.begin(), tl.gets.end());
            del_lat.insert(del_lat.end(), tl.dels.begin(), tl.dels.end());
        }
    }

    const auto g1 = clock_type::now();
    const double elapsed = std::chrono::duration_cast<std::chrono::duration<double>>(g1 - g0).count();

    store.flush();
    const auto st = store.get_stats();
    uint64_t live_logical_bytes = 0;
    if (s.threads == 1)
    {
        for (const auto& [k, v] : expected) live_logical_bytes += k.size() + v.size();
    }
    else
    {
        live_logical_bytes = static_cast<uint64_t>(s.key_count) * (15ULL + static_cast<uint64_t>(s.value_size));
    }
    const double space_amp = live_logical_bytes > 0
                                 ? static_cast<double>(st.live_sst_bytes) / static_cast<double>(live_logical_bytes)
                                 : 0.0;

    const auto tc0 = clock_type::now();
    store.close();
    const double close_drain_s = std::chrono::duration_cast<std::chrono::duration<double>>(clock_type::now() - tc0).count();

    return ScenarioResult{
        static_cast<double>(s.total_ops) / elapsed,
        elapsed,
        close_drain_s,
        success.load(),
        fail.load(),
        mismatches.load(),
        percentile(put_lat, 50), percentile(put_lat, 95), percentile(put_lat, 99),
        percentile(get_lat, 50), percentile(get_lat, 95), percentile(get_lat, 99),
        percentile(del_lat, 50), percentile(del_lat, 95), percentile(del_lat, 99),
        st.sst_write_amplification(),
        st.total_write_amplification(),
        space_amp,
        st.cache_hit_rate() * 100.0,
        st.bloom_reject_rate() * 100.0,
        st.compactions_completed,
        st.write_stalls,
        st.live_sst_bytes,
    };
}

static int parse_int(const char* v)
{
    char* e = nullptr;
    errno = 0;
    long n = std::strtol(v, &e, 10);
    if (e == v || *e != '\0' || errno == ERANGE || n < 0 || n > std::numeric_limits<int>::max())
        throw std::invalid_argument("invalid nonnegative integer");
    return static_cast<int>(n);
}

int main(int argc, char** argv)
{
    try
    {
        int ops = 8000, keys = 1000, vsize = 64, threads = 1;
        std::string compaction = "leveled";
        uint32_t seed = 42;
        bool single = false;
        bool compare = false;
        bool zipfian = false;
        std::string sname;
        int rratio = 70, dratio = 0;
        Options base_opts;

        for (int i = 1; i < argc; ++i)
        {
            std::string a = argv[i];
            if (a == "--ops" && i + 1 < argc) ops = parse_int(argv[++i]);
            else if (a == "--keys" && i + 1 < argc) keys = parse_int(argv[++i]);
            else if (a == "--value-size" && i + 1 < argc) vsize = parse_int(argv[++i]);
            else if (a == "--seed" && i + 1 < argc) seed = static_cast<uint32_t>(parse_int(argv[++i]));
            else if (a == "--read-ratio" && i + 1 < argc) rratio = parse_int(argv[++i]);
            else if (a == "--delete-ratio" && i + 1 < argc) dratio = parse_int(argv[++i]);
            else if (a == "--threads" && i + 1 < argc) threads = parse_int(argv[++i]);
            else if (a == "--memtable-kb" && i + 1 < argc) base_opts.memtable_size_threshold = static_cast<size_t>(parse_int(argv[++i])) * 1024ULL;
            else if (a == "--l1-max-kb" && i + 1 < argc) base_opts.l1_max_bytes = static_cast<size_t>(parse_int(argv[++i])) * 1024ULL;
            else if (a == "--target-sst-kb" && i + 1 < argc) base_opts.target_sst_file_size = static_cast<size_t>(parse_int(argv[++i])) * 1024ULL;
            else if (a == "--cache-mb" && i + 1 < argc) base_opts.block_cache_bytes = static_cast<size_t>(parse_int(argv[++i])) * 1024ULL * 1024ULL;
            else if (a == "--sync" && i + 1 < argc)
            {
                std::string sm = argv[++i];
                if (sm == "none") base_opts.wal_sync = SyncMode::kNone;
                else if (sm == "flush") base_opts.wal_sync = SyncMode::kFlushOnly;
                else if (sm == "fsync") base_opts.wal_sync = SyncMode::kFsync;
                else throw std::invalid_argument("unknown sync mode: " + sm);
            }
            else if (a == "--zipf") zipfian = true;
            else if (a == "--compare") compare = true;
            else if (a == "--scenario" && i + 1 < argc) { single = true; sname = argv[++i]; }
            else if (a == "--correctness") { return correctness_check() ? 0 : 1; }
            else if (a == "--compaction" && i + 1 < argc) compaction = argv[++i];
            else throw std::invalid_argument("unknown option or missing value: " + a);
        }
        if (ops <= 0 || keys <= 0 || vsize <= 0 || threads <= 0 || rratio > 100 || dratio > 100 || rratio + dratio > 100)
            throw std::invalid_argument("invalid benchmark parameters");

        std::vector<CompactionType> ctypes;
        if (compare)
        {
            ctypes = {CompactionType::kLeveled, CompactionType::kSizeTiered};
        }
        else
        {
            ctypes = {(compaction == "size-tiered") ? CompactionType::kSizeTiered : CompactionType::kLeveled};
        }

        std::vector<Scenario> scenarios;
        for (CompactionType ctype : ctypes)
        {
            if (single)
            {
                scenarios.push_back({ctype, sname, ops, rratio, dratio, keys, vsize, seed, threads, zipfian, base_opts});
            }
            else
            {
                scenarios.push_back({ctype, "write_heavy", ops, 10, 0, keys, vsize, seed, threads, zipfian, base_opts});
                scenarios.push_back({ctype, "mixed", ops, 60, 10, keys, vsize, seed, threads, zipfian, base_opts});
                scenarios.push_back({ctype, "read_heavy", ops, 90, 0, keys, vsize, seed, threads, zipfian, base_opts});
                scenarios.push_back({ctype, "mixed_with_delete", ops, 50, 20, keys, vsize, seed, threads, zipfian, base_opts});
            }
        }

        std::cout << "scenario,compaction,elapsed_s,close_drain_s,throughput_ops_s,success,get_misses,mismatches,"
                     "put_p50_us,put_p95_us,put_p99_us,"
                     "get_p50_us,get_p95_us,get_p99_us,"
                     "del_p50_us,del_p95_us,del_p99_us,"
                     "sst_wa,total_wa,space_amp,cache_hit_pct,bloom_reject_pct,compactions,write_stalls,live_sst_bytes\n";

        bool correct = true;
        for (auto& s : scenarios)
        {
            auto r = run_scenario(s);
            const char* cname = (s.ctype == CompactionType::kLeveled) ? "leveled" : "size-tiered";
            std::cout << s.name << "," << cname << ","
                      << r.elapsed_s << "," << r.close_drain_s << "," << r.throughput << ","
                      << r.success << "," << r.fail << "," << r.mismatches << ","
                      << r.put_p50 << "," << r.put_p95 << "," << r.put_p99 << ","
                      << r.get_p50 << "," << r.get_p95 << "," << r.get_p99 << ","
                      << r.del_p50 << "," << r.del_p95 << "," << r.del_p99 << ","
                      << std::fixed << std::setprecision(3)
                      << r.sst_wa << "," << r.total_wa << "," << r.space_amp << ","
                      << std::setprecision(2) << r.cache_hit_pct << "," << r.bloom_reject_pct << ","
                      << r.compactions << "," << r.write_stalls << "," << r.live_sst_bytes << "\n";
            std::cout << std::defaultfloat << std::setprecision(6);
            correct = correct && r.mismatches == 0;
        }
        return correct ? 0 : 1;
    }
    catch (const std::exception& error)
    {
        std::cerr << "benchmark: " << error.what() << '\n';
        return 2;
    }
}
