#ifndef MINI_LEVELDB_MINI_KV_STORE_H
#define MINI_LEVELDB_MINI_KV_STORE_H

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
    bool closed_ = false;

    // --- Active In-Memory Skip List ---
    mutable std::shared_mutex rw_mutex;
    std::shared_ptr<mem_table> data_ = std::make_shared<mem_table>();
    std::atomic<uint64_t> current_seq_{0};
    size_t memtable_size_threshold_ = 4096;

    // --- Segmented Checksummed Write-Ahead Log ---
#ifdef _WIN32
    std::ofstream wal_file_;
#else
    int wal_fd_ = -1;
#endif
    mutable std::mutex wal_mutex_;
    uint64_t active_wal_id_ = 1;
    uint64_t max_flushed_wal_id_ = 0;
    uint64_t next_wal_id_ = 1;
    uint64_t pending_legacy_wal_cleanup_id_ = 0;
    std::vector<std::byte> wal_scratch_buf_;

    void open_wal_segment(uint64_t wal_id);
    void close_wal_segment();
    void append_to_wal(OperationType type, uint64_t seq, std::string_view key, std::string_view value);
    void replay_wal_files();
    void replay_segmented_wal(const std::filesystem::path& path, uint64_t wal_id);
    void replay_legacy_wal(const std::filesystem::path& path);
    void cleanup_flushed_wals(uint64_t flushed_wal_id);

    // --- Cache: LRU Block Retrieval ---
    struct BlockPos
    {
        uint64_t sst_id;
        uint64_t offset;
        bool operator==(const BlockPos& other) const
        {
            return sst_id == other.sst_id && offset == other.offset;
        }
    };
    struct BlockPosHash
    {
        size_t operator()(const BlockPos& k) const
        {
            return std::hash<uint64_t>()(k.sst_id) ^ (std::hash<uint64_t>()(k.offset) << 1);
        }
    };
    struct lru_cache
    {
        const size_t capacity_ = 1024;
        mutable std::mutex mtx_;
        struct block_elem
        {
            BlockPos pos;
            std::vector<std::byte> data;
        };
        mutable std::list<std::shared_ptr<block_elem>> lru_queue_;
        mutable std::unordered_map<BlockPos, decltype(lru_queue_)::iterator, BlockPosHash> block_map_;
    } search_cache_;

    std::shared_ptr<const std::vector<std::byte>> fetch_block(uint64_t, uint64_t, uint64_t) const;
    SearchResult search_in_sstable_meta(std::string_view key, const TableMeta& meta) const;

    // --- Background Flush & Compaction Thread ---
    mutable std::shared_mutex bg_mutex_;
    std::deque<std::shared_ptr<mem_table>> bg_queue_;
    std::condition_variable_any bg_cv_;
    std::condition_variable_any flush_done_cv_;
    uint64_t completed_flush_seq_ = 0;
    uint64_t submitted_flush_seq_ = 0;
    void background_compaction_routine();
    std::thread bg_thread_;
    std::atomic<bool> stop_bg_thread_{false};
    std::exception_ptr bg_error_;
    void flush_imm_to_sstable(const std::shared_ptr<mem_table>&);

    class sst_scanner
    {
        std::ifstream file_;
        uint64_t index_offset_ = 0;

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

    // --- SST v2 Trailer + Bloom Helpers ---
    using index_record = IndexRecord;
    static void write_sst_trailer(std::ofstream& sst_file,
                                  uint64_t index_offset,
                                  const std::vector<IndexRecord>& sparse_index,
                                  const std::vector<uint8_t>& bloom_data,
                                  std::string_view min_key,
                                  std::string_view max_key,
                                  uint64_t max_seq);
    static uint32_t bloom_hash(std::string_view, uint32_t);
    std::vector<uint8_t> generate_bloom_filter(const std::vector<std::string>&) const;
    bool may_exist_in_meta(const TableMeta& meta, std::string_view key) const;

    // --- Observability Counters ---
    struct AtomicStats
    {
        std::atomic<uint64_t> puts{0};
        std::atomic<uint64_t> erases{0};
        std::atomic<uint64_t> gets{0};
        std::atomic<uint64_t> logical_bytes_written{0};
        std::atomic<uint64_t> wal_bytes_written{0};
        std::atomic<uint64_t> flush_bytes_written{0};
        std::atomic<uint64_t> compaction_bytes_read{0};
        std::atomic<uint64_t> compaction_bytes_written{0};
        std::atomic<uint64_t> flushes_completed{0};
        std::atomic<uint64_t> compactions_completed{0};
        std::atomic<uint64_t> write_stalls{0};
        std::atomic<uint64_t> cache_hits{0};
        std::atomic<uint64_t> cache_misses{0};
        std::atomic<uint64_t> bloom_checks{0};
        std::atomic<uint64_t> bloom_rejections{0};
        std::atomic<uint64_t> range_pruned{0};
        std::atomic<uint64_t> sst_disk_reads{0};
    };
    mutable AtomicStats stats_;
};

#endif // MINI_LEVELDB_MINI_KV_STORE_H
