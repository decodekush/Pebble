#ifndef MINI_LEVELDB_MINI_KV_STORE_H
#define MINI_LEVELDB_MINI_KV_STORE_H

#include <array>
#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <deque>
#include <exception>
#include <filesystem>
#include <fstream>
#include <list>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <vector>

#include "mini_leveldb/compaction.h"
#include "mini_leveldb/mem_table.h"
#include "mini_leveldb/options.h"

struct IndexRecord
{
    std::string key;
    uint64_t offset = 0;
};

// Immutable metadata and disk lifetime owner for one SSTable.
// Marked obsolete once compaction publishes a newer Version; unlinked when
// the last in-flight reader drops its shared_ptr<const TableMeta>.
struct TableMeta
{
    uint64_t sst_id = 0;
    uint64_t file_size = 0;
    uint64_t data_end = 0;
    uint64_t max_seq = 0;
    std::string min_key;
    std::string max_key;
    std::vector<IndexRecord> sparse_index;
    std::vector<uint8_t> bloom_filter;
    bool may_have_cross_block_duplicates = false;
    bool has_restarts = false;
    bool uses_double_hash_bloom = false;

    std::filesystem::path file_path;
    mutable std::atomic<bool> obsolete{false};

    ~TableMeta()
    {
        if (obsolete.load(std::memory_order_acquire) && !file_path.empty())
        {
            std::error_code ec;
            std::filesystem::remove(file_path, ec);
        }
    }
};

struct Version
{
    std::vector<std::vector<std::shared_ptr<const TableMeta>>> levels;
};

struct SuperVersion
{
    std::shared_ptr<const mem_table> active;
    std::vector<std::shared_ptr<const mem_table>> immutables;
    std::shared_ptr<const Version> version;
    bool closed = false;
};

// Shared block builder that writes v3 data blocks with intra-block restart points.
class SstBlockBuilder
{
public:
    SstBlockBuilder(std::ofstream& out, size_t block_size, size_t restart_interval);

    void add_raw_record(std::string_view key, uint64_t seq, std::span<const std::byte> raw_payload);
    void add_parsed_record(std::string_view key, uint64_t seq, OperationType type, std::string_view value);
    void finish();

    [[nodiscard]] uint64_t data_bytes_written() const noexcept { return file_offset_; }
    [[nodiscard]] uint64_t approx_bytes() const noexcept { return file_offset_ + block_buf_.size(); }
    [[nodiscard]] uint64_t max_seq() const noexcept { return max_seq_; }
    [[nodiscard]] const std::string& min_key() const noexcept { return min_key_; }
    [[nodiscard]] const std::string& max_key() const noexcept { return max_key_; }
    [[nodiscard]] bool empty() const noexcept { return !have_any_record_; }
    [[nodiscard]] std::vector<IndexRecord> take_sparse_index() { return std::move(sparse_index_); }
    [[nodiscard]] std::vector<std::string> take_bloom_keys() { return std::move(bloom_keys_); }

private:
    void prepare_for_key(std::string_view key);
    void flush_block();

    std::ofstream& out_;
    size_t block_size_;
    size_t restart_interval_;

    std::vector<std::byte> block_buf_;
    std::vector<uint32_t> restarts_;
    size_t records_since_restart_ = 0;

    uint64_t file_offset_ = 0;
    uint64_t max_seq_ = 0;
    std::string block_first_key_;
    std::string min_key_;
    std::string max_key_;
    std::string prev_key_;
    bool have_any_record_ = false;

    std::vector<IndexRecord> sparse_index_;
    std::vector<std::string> bloom_keys_;
};

// Database Interface
class mini_kv_store
{
    friend class CompactionStrategy;
    friend class LeveledCompaction;
    friend class SizeTieredCompaction;

public:
    explicit mini_kv_store(CompactionType compaction_type = CompactionType::kLeveled);
    explicit mini_kv_store(Options options);
    ~mini_kv_store();

    // Prevent copying and moving
    mini_kv_store(const mini_kv_store&) = delete;
    mini_kv_store& operator=(const mini_kv_store&) = delete;
    mini_kv_store(mini_kv_store&&) = delete;
    mini_kv_store& operator=(mini_kv_store&&) = delete;

    void close();
    void flush();
    [[nodiscard]] std::string get(std::string_view key) const;
    void put(std::string_view key, std::string_view value);
    void erase(std::string_view key);

    [[nodiscard]] EngineStats get_stats() const;
    [[nodiscard]] const Options& options() const noexcept { return options_; }

private:
    Options options_;
    std::filesystem::path db_dir_;

    mutable std::shared_mutex lifecycle_mutex_;
    std::atomic<bool> closed_{false};

    // --- Active In-Memory Skip List (lock-free reads, serialized writers) ---
    mutable std::mutex write_mutex_;
    mutable std::mutex active_mtx_;
    std::shared_ptr<mem_table> data_;
    std::atomic<uint64_t> current_seq_{0};
    size_t memtable_size_threshold_ = 4096;

    // --- Striped SuperVersion for Contention-Free Concurrent Reads ---
    static constexpr size_t kReaderStripes = 16;
    struct alignas(64) ReaderStripe
    {
        mutable std::shared_mutex mtx;
        std::shared_ptr<const SuperVersion> sv;
    };
    std::array<ReaderStripe, kReaderStripes> reader_stripes_;
    mutable std::mutex sv_publish_mtx_;
    void publish_super_version();

    void apply_mutation(OperationType type, std::string_view key, std::string_view value);
    void rotate_memtable_locked();
    void maybe_wait_for_backpressure_locked();

    // --- Segmented Checksummed Write-Ahead Log ---
#ifdef _WIN32
    std::ofstream wal_file_;
#else
    int wal_fd_ = -1;
#endif
    mutable std::mutex wal_mutex_;
    uint64_t active_wal_id_ = 1;
    uint64_t max_flushed_wal_id_ = 0;
    std::atomic<uint64_t> next_wal_id_{1};
    uint64_t pending_legacy_wal_cleanup_id_ = 0;
    std::vector<std::byte> wal_scratch_buf_;

    void open_wal_segment(uint64_t wal_id);
    void close_wal_segment();
    void append_to_wal(OperationType type, uint64_t seq, std::string_view key, std::string_view value);
    void replay_wal_files();
    void replay_segmented_wal(const std::filesystem::path& path, uint64_t wal_id);
    void replay_legacy_wal(const std::filesystem::path& path);
    void cleanup_flushed_wals(uint64_t flushed_wal_id);

    // --- 16-Shard Byte-Bounded LRU Block Cache ---
    struct BlockPos
    {
        uint64_t sst_id;
        uint64_t offset;
        bool operator==(const BlockPos& other) const noexcept
        {
            return sst_id == other.sst_id && offset == other.offset;
        }
    };
    struct BlockPosHash
    {
        size_t operator()(const BlockPos& k) const noexcept
        {
            uint64_t h = k.sst_id * 0x9E3779B97F4A7C15ULL;
            h ^= k.offset + 0xBF58476D1CE4E5B9ULL + (h << 6U) + (h >> 2U);
            return static_cast<size_t>(h);
        }
    };
    struct ShardedBlockCache
    {
        static constexpr size_t kNumShards = 16;
        struct BlockElem
        {
            BlockPos pos;
            std::vector<std::byte> data;
        };
        struct Shard
        {
            mutable std::mutex mtx;
            std::list<std::shared_ptr<BlockElem>> lru_queue;
            std::unordered_map<BlockPos, decltype(lru_queue)::iterator, BlockPosHash> block_map;
            size_t used_bytes = 0;
            size_t max_bytes = 512 * 1024;
        };
        std::array<Shard, kNumShards> shards;
        bool enabled = true;

        void configure(size_t total_bytes);
        [[nodiscard]] size_t shard_index(const BlockPos& pos) const noexcept
        {
            return BlockPosHash{}(pos) & (kNumShards - 1);
        }
    };
    mutable ShardedBlockCache block_cache_;

    // --- LRU Open FD Cache for stateless pread() ---
#ifndef _WIN32
    struct CachedFd
    {
        int fd = -1;
        explicit CachedFd(int f) noexcept : fd(f) {}
        ~CachedFd();
        CachedFd(const CachedFd&) = delete;
        CachedFd& operator=(const CachedFd&) = delete;
    };
    struct FdCache
    {
        mutable std::mutex mtx;
        size_t capacity = 128;
        std::list<std::pair<uint64_t, std::shared_ptr<CachedFd>>> lru;
        std::unordered_map<uint64_t, decltype(lru)::iterator> map;

        std::shared_ptr<CachedFd> get_or_open(uint64_t sst_id, const std::filesystem::path& path);
        void evict(uint64_t sst_id);
    };
    mutable FdCache fd_cache_;
#endif

    std::shared_ptr<const std::vector<std::byte>> fetch_block(const TableMeta& meta,
                                                              uint64_t block_offset,
                                                              uint64_t next_offset,
                                                              size_t stripe_idx) const;
    SearchResult search_in_sstable_meta(std::string_view key, const TableMeta& meta, size_t stripe_idx) const;

    // --- Background Flush & Compaction Thread ---
    mutable std::mutex bg_mutex_;
    std::deque<std::shared_ptr<mem_table>> bg_queue_;
    std::condition_variable bg_cv_;
    std::condition_variable flush_done_cv_;
    uint64_t completed_flush_seq_ = 0;
    uint64_t submitted_flush_seq_ = 0;
    std::atomic<bool> compaction_requested_{false};
    void background_compaction_routine();
    std::thread bg_thread_;
    std::atomic<bool> stop_bg_thread_{false};
    std::exception_ptr bg_error_;
    void flush_imm_to_sstable(const std::shared_ptr<mem_table>&);

    class sst_scanner
    {
        std::ifstream file_;
        bool is_v3_ = false;
        uint64_t index_offset_ = 0;
        std::vector<std::pair<uint64_t, uint64_t>> v3_blocks_;
        size_t next_block_idx_ = 0;
        std::vector<std::byte> cur_block_;
        size_t cur_offset_ = 0;
        size_t cur_records_end_ = 0;
        uint64_t legacy_pos_ = 0;

        bool load_next_v3_block();

    public:
        explicit sst_scanner(const std::string& path);

        [[nodiscard]] bool has_next();
        [[nodiscard]] ParsedRecord next();
    };

    std::unique_ptr<CompactionStrategy> compaction_strategy_;
    CompactionType compaction_type_;

    // --- Versioned Multi-Level File Matrix ---
    mutable std::shared_mutex manifest_mutex_;
    mutable std::shared_mutex version_mutex_;
    std::shared_ptr<const Version> current_version_;
    std::atomic<uint64_t> next_sst_id_{1};

    [[nodiscard]] std::shared_ptr<const Version> snapshot_version() const;
    void publish_version_locked(std::shared_ptr<const Version> new_version,
                                const std::vector<std::shared_ptr<const TableMeta>>& retired_tables);

    [[nodiscard]] std::string generate_sst_filename(uint64_t id) const;
    [[nodiscard]] std::filesystem::path generate_wal_path(uint64_t id) const;
    [[nodiscard]] std::filesystem::path manifest_path() const;
    [[nodiscard]] std::filesystem::path manifest_tmp_path() const;
    void save_manifest_for_version(const Version& ver) const;
    void load_manifest_and_rebuild_cache();
    void sync_file_if_required(const std::filesystem::path& p) const;

    // --- SST v3 Trailer + Double-Hash Bloom Helpers ---
    using index_record = IndexRecord;
    static void write_sst_trailer(std::ofstream& sst_file,
                                  uint64_t index_offset,
                                  const std::vector<IndexRecord>& sparse_index,
                                  const std::vector<uint8_t>& bloom_data,
                                  std::string_view min_key,
                                  std::string_view max_key,
                                  uint64_t max_seq);
    static std::pair<uint32_t, uint32_t> bloom_double_hash(std::string_view key) noexcept;
    static uint32_t bloom_hash(std::string_view key, uint32_t seed) noexcept;
    std::vector<uint8_t> generate_bloom_filter(const std::vector<std::string>& keys) const;
    bool may_exist_in_meta(const TableMeta& meta, std::string_view key, size_t stripe_idx) const;

    // --- Observability Counters (cache-line striped hot counters) ---
    struct alignas(64) HotStatStripe
    {
        std::atomic<uint64_t> puts{0};
        std::atomic<uint64_t> erases{0};
        std::atomic<uint64_t> gets{0};
        std::atomic<uint64_t> logical_bytes_written{0};
        std::atomic<uint64_t> wal_bytes_written{0};
        std::atomic<uint64_t> cache_hits{0};
        std::atomic<uint64_t> cache_misses{0};
        std::atomic<uint64_t> bloom_checks{0};
        std::atomic<uint64_t> bloom_rejections{0};
        std::atomic<uint64_t> range_pruned{0};
        std::atomic<uint64_t> sst_disk_reads{0};
    };
    mutable std::array<HotStatStripe, kReaderStripes> hot_stats_;

    struct AtomicStats
    {
        std::atomic<uint64_t> flush_bytes_written{0};
        std::atomic<uint64_t> compaction_bytes_read{0};
        std::atomic<uint64_t> compaction_bytes_written{0};
        std::atomic<uint64_t> flushes_completed{0};
        std::atomic<uint64_t> compactions_completed{0};
        std::atomic<uint64_t> write_stalls{0};
    };
    mutable AtomicStats stats_;
};

#endif // MINI_LEVELDB_MINI_KV_STORE_H
