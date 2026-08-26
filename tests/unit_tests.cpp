#include "mini_leveldb/coding.h"
#include "mini_leveldb/crc32.h"
#include "mini_leveldb/mem_table.h"
#include "mini_leveldb/mini_kv_store.h"

#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <iostream>
#include <map>
#include <sstream>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

namespace fs = std::filesystem;
static int assertions = 0;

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
            path_ = fs::temp_directory_path() / ("mini-leveldb-unit-" + std::to_string(seed) + "-" + std::to_string(i));
            if (fs::create_directory(path_)) return;
        }
        throw std::runtime_error("cannot create isolated unit test directory");
    }
    ~temporary_directory()
    {
        std::error_code ignored;
        fs::remove_all(path_, ignored);
    }
    [[nodiscard]] const fs::path& path() const noexcept { return path_; }
};

static void coding_roundtrip()
{
    const uint8_t u8 = 0xA5;
    const uint32_t u32 = 0xDEADBEEFU;
    const uint64_t u64 = 0x0123456789ABCDEFULL;

    const auto b8 = coding::encode_fixed(u8);
    const auto b32 = coding::encode_fixed(u32);
    const auto b64 = coding::encode_fixed(u64);

    require(coding::decode_fixed<uint8_t>(b8) == u8, "uint8 fixed roundtrip");
    require(coding::decode_fixed<uint32_t>(b32) == u32, "uint32 fixed roundtrip");
    require(coding::decode_fixed<uint64_t>(b64) == u64, "uint64 fixed roundtrip");

    std::stringstream ss(std::ios::in | std::ios::out | std::ios::binary);
    coding::write_raw(ss, u32);
    coding::write_slice(ss, std::string_view("hello\0world", 11));
    const std::array<uint8_t, 4> buf_in{1, 2, 3, 4};
    coding::write_buffer(ss, std::span<const uint8_t>{buf_in});

    ss.seekg(0);
    uint32_t r32 = 0;
    require(coding::read_raw(ss, r32) && r32 == u32, "stream read_raw");
    const std::string rs = coding::read_slice(ss, 11);
    require(rs == std::string("hello\0world", 11), "stream read_slice preserves embedded null");
    std::array<uint8_t, 4> buf_out{};
    require(coding::read_buffer(ss, std::span<uint8_t>{buf_out}) && buf_out == buf_in, "stream read_buffer");
}

static void crc32_vectors()
{
    // Standard IEEE 802.3 CRC-32 check value
    require(coding::crc32("123456789") == 0xCBF43926U, "IEEE CRC32 standard vector");
    require(coding::crc32("") == 0x00000000U, "empty buffer CRC32 is 0");

    // Incremental chaining matches one-shot CRC
    const std::string full = "alpha-beta-gamma-delta";
    const uint32_t oneshot = coding::crc32(full);
    const uint32_t part1 = coding::crc32(std::string_view(full).substr(0, 10));
    const uint32_t chained = coding::crc32(std::string_view(full).substr(10), part1);
    require(chained == oneshot, "incremental CRC32 chaining matches one-shot");

    // Every single-bit flip in payload changes CRC
    std::string mutated = full;
    for (size_t i = 0; i < mutated.size(); ++i)
    {
        for (int bit = 0; bit < 8; ++bit)
        {
            mutated[i] ^= static_cast<char>(1U << bit);
            require(coding::crc32(mutated) != oneshot, "single-bit flip detected");
            mutated[i] ^= static_cast<char>(1U << bit);
        }
    }
}

static void memtable_ordering_versions()
{
    mem_table mt(16 * 1024);
    mt.insert_record("charlie", 1, "c1");
    mt.insert_record("alpha", 2, "a2");
    mt.insert_record("bravo", 3, "b3");
    mt.insert_record("alpha", 5, "a5");
    mt.insert_tombstone("bravo", 6);
    mt.insert_record("", 7, "empty-key");
    const std::string bin_key("k\0z", 3);
    const std::string bin_val("v\0y", 3);
    mt.insert_record(bin_key, 8, bin_val);

    require(mt.get("alpha").status == SearchStatus::kFoundValue && mt.get("alpha").value == "a5",
            "newest seq wins in memtable");
    require(mt.get("bravo").status == SearchStatus::kFoundDeletion, "tombstone masks older seq");
    require(mt.get("missing").status == SearchStatus::kNotFound, "missing key returns kNotFound");
    require(mt.get("").status == SearchStatus::kFoundValue && mt.get("").value == "empty-key", "empty key lookup");
    require(mt.get(bin_key).status == SearchStatus::kFoundValue && mt.get(bin_key).value == bin_val,
            "binary key/value lookup");

    std::vector<std::pair<std::string, uint64_t>> seen;
    for (auto it = mt.begin(); it != mt.end(); ++it)
    {
        auto v = *it;
        seen.emplace_back(std::string(v.key), v.seq);
    }
    require(seen.size() == 7, "iterator yields all versions");
    for (size_t i = 1; i < seen.size(); ++i)
    {
        const bool ordered = (seen[i - 1].first < seen[i].first) ||
                             (seen[i - 1].first == seen[i].first && seen[i - 1].second > seen[i].second);
        require(ordered, "skip list iterator strictly ordered by (key asc, seq desc)");
    }

    // Verify approximate_memory_usage scales linearly with actual nodes (no update-vector arena leak)
    mem_table mt_big(64 * 1024);
    for (int i = 0; i < 1000; ++i)
    {
        mt_big.insert_record("key_" + std::to_string(i), static_cast<uint64_t>(i + 1), "val_12345678");
    }
    require(mt_big.approximate_memory_usage() < 150 * 1024, "bounded arena memory accounting");
}

static void memtable_lockfree_reads()
{
    mem_table mt(256 * 1024);
    constexpr int kTotalKeys = 2000;
    std::atomic<int> max_written{-1};
    std::atomic<bool> stop{false};
    std::atomic<bool> failed{false};

    std::vector<std::thread> readers;
    for (int r = 0; r < 4; ++r)
    {
        readers.emplace_back([&, r] {
            uint64_t iter = 0;
            while (!stop.load(std::memory_order_acquire))
            {
                const int w = max_written.load(std::memory_order_acquire);
                if (w >= 0)
                {
                    const int idx = static_cast<int>((iter + r * 31) % static_cast<uint64_t>(w + 1));
                    const auto res = mt.get("lk_" + std::to_string(idx));
                    if (res.status != SearchStatus::kFoundValue || res.value != "val_" + std::to_string(idx))
                    {
                        failed.store(true, std::memory_order_release);
                    }
                }
                ++iter;
            }
        });
    }

    for (int i = 0; i < kTotalKeys; ++i)
    {
        mt.insert_record("lk_" + std::to_string(i), static_cast<uint64_t>(i + 1), "val_" + std::to_string(i));
        max_written.store(i, std::memory_order_release);
    }

    stop.store(true, std::memory_order_release);
    for (auto& th : readers) th.join();
    require(!failed.load(), "lock-free memtable reads observe every committed write accurately");
}

static void bloom_filter_rates()
{
    temporary_directory dir;
    Options opts;
    opts.db_dir = dir.path();
    opts.memtable_size_threshold = 512 * 1024;
    opts.bloom_bits_per_key = 10;

    mini_kv_store store(opts);
    constexpr int kInserted = 5000;
    auto fmt_key = [](int idx, const char* suffix = "") {
        char buf[32];
        std::snprintf(buf, sizeof(buf), "present_%05d%s", idx, suffix);
        return std::string(buf);
    };
    for (int i = 0; i < kInserted; ++i)
    {
        store.put(fmt_key(i), "v");
    }
    store.flush();

    for (int i = 0; i < kInserted; ++i)
    {
        require(store.get(fmt_key(i)) == "v", "bloom filter has 0 false negatives");
    }

    const auto before = store.get_stats();
    int misses_ok = 0;
    constexpr int kProbes = 9000;
    for (int i = 0; i < kProbes; ++i)
    {
        // All probe keys lie strictly inside ["present_00000", "present_04999"]
        const int base = i % (kInserted - 1);
        const char* suf = (i < kInserted - 1) ? "_a" : "_b";
        if (store.get(fmt_key(base, suf)).empty()) ++misses_ok;
    }
    require(misses_ok == kProbes, "absent keys return empty");

    const auto after = store.get_stats();
    const uint64_t checks = after.bloom_checks - before.bloom_checks;
    const uint64_t rejects = after.bloom_rejections - before.bloom_rejections;
    const double neg_reject_rate = checks == 0 ? 0.0 : static_cast<double>(rejects) / static_cast<double>(checks);
    // Negative probes inside [min_key, max_key] hit Bloom filter; optimal-k=7 at 10 bpk gives >98.5% rejection
    require(checks == kProbes && neg_reject_rate > 0.97,
            "double-hash bloom rejects >97% of negative queries (checks=" + std::to_string(checks) +
                ", observed=" + std::to_string(neg_reject_rate) + ")");
    store.close();
}

static void sst_block_restarts()
{
    temporary_directory dir;
    Options opts;
    opts.db_dir = dir.path();
    opts.memtable_size_threshold = 256 * 1024;
    opts.block_size = 512;
    opts.block_restart_interval = 4;

    {
        mini_kv_store store(opts);
        for (int i = 0; i < 400; ++i)
        {
            char key_buf[32];
            std::snprintf(key_buf, sizeof(key_buf), "rk_%05d", i);
            store.put(key_buf, "payload_" + std::to_string(i));
        }
        store.flush();
        store.close();
    }

    mini_kv_store reopened(opts);
    for (int i = 0; i < 400; ++i)
    {
        char key_buf[32];
        std::snprintf(key_buf, sizeof(key_buf), "rk_%05d", i);
        require(reopened.get(key_buf) == "payload_" + std::to_string(i), "restart binary search finds every key");
    }
    require(reopened.get("rk_00000_mid").empty(), "non-existent key between restarts returns empty");
    reopened.close();
}

static void block_cache_eviction()
{
    temporary_directory dir;
    Options opts;
    opts.db_dir = dir.path();
    opts.memtable_size_threshold = 256 * 1024;
    opts.block_size = 512;
    opts.block_cache_bytes = 16 * 1024; // Very small cache (~1KB per shard)

    {
        mini_kv_store store(opts);
        for (int i = 0; i < 500; ++i)
        {
            char k[32];
            std::snprintf(k, sizeof(k), "bc_%05d", i);
            store.put(k, std::string(200, static_cast<char>('a' + (i % 26))));
        }
        store.flush();
        store.close();
    }

    mini_kv_store store(opts);
    // Warm up and re-read hot subset vs full working set
    for (int pass = 0; pass < 3; ++pass)
    {
        for (int i = 0; i < 500; ++i)
        {
            char k[32];
            std::snprintf(k, sizeof(k), "bc_%05d", i);
            require(store.get(k) == std::string(200, static_cast<char>('a' + (i % 26))), "cache eviction integrity");
        }
    }
    const auto stats = store.get_stats();
    require(stats.cache_misses > 0, "small cache incurs misses");

    // Now probe tiny hot subset repeatedly -> should hit cache!
    for (int r = 0; r < 20; ++r)
    {
        require(!store.get("bc_00010").empty(), "hot key readable");
    }
    const auto stats2 = store.get_stats();
    require(stats2.cache_hits > stats.cache_hits, "hot block hits sharded LRU cache");
    store.close();
}

int main(int argc, char** argv)
{
    using namespace std::string_view_literals;
    (void)0;
    const std::map<std::string, std::function<void()>> cases = {
        {"coding_roundtrip", coding_roundtrip},
        {"crc32_vectors", crc32_vectors},
        {"memtable_ordering_versions", memtable_ordering_versions},
        {"memtable_lockfree_reads", memtable_lockfree_reads},
        {"bloom_filter_rates", bloom_filter_rates},
        {"sst_block_restarts", sst_block_restarts},
        {"block_cache_eviction", block_cache_eviction},
    };
    try
    {
        if (argc != 2 || !cases.contains(argv[1])) throw std::runtime_error("provide a registered unit test case");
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
