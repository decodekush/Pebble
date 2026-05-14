#ifndef MINI_LEVELDB_OPTIONS_H
#define MINI_LEVELDB_OPTIONS_H

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <vector>

enum class CompactionType
{
    kLeveled,
    kSizeTiered
};

enum class SyncMode
{
    kNone,      // Buffered POSIX write only (OS page cache handles background writeback)
    kFlushOnly, // POSIX write() directly to OS page cache per mutation (survives SIGKILL)
    kFsync      // POSIX write() + fsync() per mutation + fsync on SST/MANIFEST/dir
};

struct Options
{
    std::filesystem::path db_dir = ".";
    CompactionType compaction_type = CompactionType::kLeveled;
    size_t memtable_size_threshold = 4096;
    size_t max_immutable_memtables = 4;
    size_t l0_compaction_trigger = 4;
    size_t l0_stop_writes_trigger = 12;
    size_t size_tiered_trigger = 4;
    size_t l1_max_bytes = 0; // 0 => auto: 10 * memtable_size_threshold
    size_t level_size_multiplier = 10;
    size_t num_levels = 7;
    size_t target_sst_file_size = 0; // 0 => auto: 2 * memtable_size_threshold
    size_t block_size = 4096;
    size_t block_restart_interval = 8;
    size_t block_cache_bytes = 8 * 1024 * 1024;
    size_t fd_cache_capacity = 128;
    size_t bloom_bits_per_key = 10;
    SyncMode wal_sync = SyncMode::kFlushOnly;

    [[nodiscard]] size_t effective_l1_max_bytes() const noexcept
    {
        return l1_max_bytes > 0 ? l1_max_bytes : std::max<size_t>(memtable_size_threshold * 10, 40960);
    }

    [[nodiscard]] size_t effective_target_sst_bytes() const noexcept
    {
        return target_sst_file_size > 0 ? target_sst_file_size
                                        : std::max<size_t>(memtable_size_threshold * 2, 8192);
    }

    static Options HighThroughput(std::filesystem::path dir = ".",
                                  CompactionType ctype = CompactionType::kLeveled)
    {
        Options opts;
        opts.db_dir = std::move(dir);
        opts.compaction_type = ctype;
        opts.memtable_size_threshold = 256 * 1024;
        opts.max_immutable_memtables = 4;
        opts.l0_compaction_trigger = 4;
        opts.l0_stop_writes_trigger = 12;
        opts.l1_max_bytes = 1024 * 1024;
        opts.target_sst_file_size = 256 * 1024;
        opts.block_cache_bytes = 32 * 1024 * 1024;
        return opts;
    }
};

struct EngineStats
{
    uint64_t puts = 0;
    uint64_t erases = 0;
    uint64_t gets = 0;
    uint64_t logical_bytes_written = 0;
    uint64_t wal_bytes_written = 0;
    uint64_t flush_bytes_written = 0;
    uint64_t compaction_bytes_read = 0;
    uint64_t compaction_bytes_written = 0;
    uint64_t flushes_completed = 0;
    uint64_t compactions_completed = 0;
    uint64_t write_stalls = 0;
    uint64_t cache_hits = 0;
    uint64_t cache_misses = 0;
    uint64_t bloom_checks = 0;
    uint64_t bloom_rejections = 0;
    uint64_t range_pruned = 0;
    uint64_t sst_disk_reads = 0;
    uint64_t live_sst_bytes = 0;
    std::vector<size_t> level_file_counts;
    std::vector<uint64_t> level_byte_sizes;

    [[nodiscard]] double sst_write_amplification() const noexcept
    {
        if (logical_bytes_written == 0) return 0.0;
        return static_cast<double>(flush_bytes_written + compaction_bytes_written) /
               static_cast<double>(logical_bytes_written);
    }

    [[nodiscard]] double total_write_amplification() const noexcept
    {
        if (logical_bytes_written == 0) return 0.0;
        return static_cast<double>(wal_bytes_written + flush_bytes_written + compaction_bytes_written) /
               static_cast<double>(logical_bytes_written);
    }

    [[nodiscard]] double cache_hit_rate() const noexcept
    {
        const uint64_t total = cache_hits + cache_misses;
        return total == 0 ? 0.0 : static_cast<double>(cache_hits) / static_cast<double>(total);
    }

    [[nodiscard]] double bloom_reject_rate() const noexcept
    {
        return bloom_checks == 0 ? 0.0
                                 : static_cast<double>(bloom_rejections) / static_cast<double>(bloom_checks);
    }
};

#endif // MINI_LEVELDB_OPTIONS_H
