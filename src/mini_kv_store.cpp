#include <algorithm>
#include <array>
#include <cerrno>
#include <charconv>
#include <cmath>
#include <cstring>
#include <filesystem>
#include <iomanip>
#include <limits>
#include <mutex>
#include <queue>
#include <ranges>
#include <sstream>
#include <stdexcept>

#ifdef _WIN32
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#else
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>
#endif

#include "mini_leveldb/coding.h"
#include "mini_leveldb/crc32.h"
#include "mini_leveldb/mem_table.h"
#include "mini_leveldb/mini_kv_store.h"

namespace
{
    constexpr std::array<uint8_t, 4> kWalMagic = {'M', 'W', 'A', 'L'};
    constexpr uint32_t kWalVersion = 2;
    constexpr uint64_t kManifestV2Magic = 0x4D4E463256320002ULL; // "MNF2V2\0\2"
    constexpr uint64_t kSstV2Magic = 0x5353543256320002ULL;      // "SST2V2\0\2"
    constexpr uint64_t kSstV3Magic = 0x5353543256330003ULL;      // "SST2V3\0\3"

    bool parse_wal_filename_id(const std::filesystem::path& path, uint64_t& id_out)
    {
        const std::string name = path.filename().string();
        if (name.size() < 9 || !name.starts_with("wal_") || !name.ends_with(".log"))
        {
            return false;
        }
        const std::string_view digits(name.data() + 4, name.size() - 8);
        if (digits.empty()) return false;
        uint64_t parsed = 0;
        const auto [ptr, ec] = std::from_chars(digits.data(), digits.data() + digits.size(), parsed);
        if (ec != std::errc{} || ptr != digits.data() + digits.size()) return false;
        id_out = parsed;
        return true;
    }

    size_t compute_arena_hint(size_t threshold) noexcept
    {
        const size_t doubled = threshold > (std::numeric_limits<size_t>::max() / 2)
                                   ? threshold
                                   : threshold * 2;
        return std::clamp<size_t>(doubled, 16 * 1024, 4 * 1024 * 1024);
    }

    size_t current_thread_stripe() noexcept
    {
        static std::atomic<size_t> next_id{0};
        thread_local const size_t id = next_id.fetch_add(1, std::memory_order_relaxed) & 15U;
        return id;
    }

#ifndef _WIN32
    void write_all_fd(int fd, std::span<const std::byte> data)
    {
        size_t written = 0;
        while (written < data.size())
        {
            const ssize_t n = ::write(fd, data.data() + written, data.size() - written);
            if (n < 0)
            {
                if (errno == EINTR) continue;
                throw std::runtime_error("POSIX write failed: " + std::string(std::strerror(errno)));
            }
            if (n == 0)
            {
                throw std::runtime_error("POSIX write returned 0 bytes");
            }
            written += static_cast<size_t>(n);
        }
    }

    bool pread_all_fd(int fd, std::span<std::byte> buf, uint64_t offset)
    {
        size_t total = 0;
        while (total < buf.size())
        {
            const ssize_t n = ::pread(fd,
                                      buf.data() + total,
                                      buf.size() - total,
                                      static_cast<off_t>(offset + total));
            if (n < 0)
            {
                if (errno == EINTR) continue;
                return false;
            }
            if (n == 0) return false;
            total += static_cast<size_t>(n);
        }
        return true;
    }

    void fsync_fd_strict(int fd)
    {
        while (::fsync(fd) < 0)
        {
            if (errno == EINTR) continue;
            throw std::runtime_error("fsync failed: " + std::string(std::strerror(errno)));
        }
    }

    void fsync_file_path(const std::filesystem::path& p)
    {
        const int fd = ::open(p.c_str(), O_RDONLY);
        if (fd < 0) return;
        const int rc = ::fsync(fd);
        ::close(fd);
        if (rc < 0 && errno != EINVAL && errno != ENOTSUP)
        {
            throw std::runtime_error("fsync file failed: " + std::string(std::strerror(errno)));
        }
    }

    void fsync_dir_path(const std::filesystem::path& dir)
    {
        const std::filesystem::path target = dir.empty() ? std::filesystem::path(".") : dir;
        const int fd = ::open(target.c_str(), O_RDONLY);
        if (fd < 0) return;
        const int rc = ::fsync(fd);
        ::close(fd);
        if (rc < 0 && errno != EINVAL && errno != ENOTSUP)
        {
            throw std::runtime_error("fsync directory failed: " + std::string(std::strerror(errno)));
        }
    }
#endif
} // namespace

// ============================================================================
// SstBlockBuilder
// ============================================================================

SstBlockBuilder::SstBlockBuilder(std::ofstream& out, size_t block_size, size_t restart_interval)
    : out_(out),
      block_size_(std::max<size_t>(block_size, 512)),
      restart_interval_(std::max<size_t>(restart_interval, 1))
{
    block_buf_.reserve(block_size_ + 256);
    restarts_.reserve(32);
}

void SstBlockBuilder::prepare_for_key(std::string_view key)
{
    if (!have_any_record_)
    {
        min_key_ = std::string(key);
        block_first_key_ = min_key_;
        have_any_record_ = true;
    }
    else if (!block_buf_.empty() && block_buf_.size() >= block_size_ && key != prev_key_)
    {
        flush_block();
        block_first_key_ = std::string(key);
    }

    if (restarts_.empty() || (records_since_restart_ >= restart_interval_ && key != prev_key_))
    {
        restarts_.push_back(static_cast<uint32_t>(block_buf_.size()));
        records_since_restart_ = 0;
    }
}

void SstBlockBuilder::add_raw_record(std::string_view key, uint64_t seq, std::span<const std::byte> raw_payload)
{
    prepare_for_key(key);
    block_buf_.insert(block_buf_.end(), raw_payload.begin(), raw_payload.end());
    ++records_since_restart_;
    if (seq > max_seq_) max_seq_ = seq;
    prev_key_.assign(key);
    max_key_ = prev_key_;
    bloom_keys_.emplace_back(key);
}

void SstBlockBuilder::add_parsed_record(std::string_view key, uint64_t seq, OperationType type, std::string_view value)
{
    prepare_for_key(key);

    const uint32_t key_size = static_cast<uint32_t>(key.size());
    const uint32_t internal_key_size = key_size + static_cast<uint32_t>(sizeof(uint64_t));
    const uint32_t value_size = static_cast<uint32_t>(value.size());
    const size_t rec_bytes = sizeof(uint32_t) + internal_key_size + sizeof(uint32_t) + value_size;

    const size_t old_size = block_buf_.size();
    block_buf_.resize(old_size + rec_bytes);
    std::byte* dst = block_buf_.data() + old_size;

    const auto iks_b = coding::encode_fixed(internal_key_size);
    std::memcpy(dst, iks_b.data(), iks_b.size());
    dst += iks_b.size();

    if (key_size > 0)
    {
        std::memcpy(dst, key.data(), key_size);
        dst += key_size;
    }

    const uint64_t pack = (seq << 8U) | static_cast<uint8_t>(type);
    const auto pack_b = coding::encode_fixed(pack);
    std::memcpy(dst, pack_b.data(), pack_b.size());
    dst += pack_b.size();

    const auto vsz_b = coding::encode_fixed(value_size);
    std::memcpy(dst, vsz_b.data(), vsz_b.size());
    dst += vsz_b.size();

    if (value_size > 0)
    {
        std::memcpy(dst, value.data(), value_size);
    }

    ++records_since_restart_;
    if (seq > max_seq_) max_seq_ = seq;
    prev_key_.assign(key);
    max_key_ = prev_key_;
    bloom_keys_.emplace_back(key);
}

void SstBlockBuilder::flush_block()
{
    if (block_buf_.empty()) return;

    sparse_index_.emplace_back(IndexRecord{std::move(block_first_key_), file_offset_});

    const uint32_t num_restarts = static_cast<uint32_t>(restarts_.size());
    const size_t trailer_bytes = restarts_.size() * sizeof(uint32_t) + sizeof(uint32_t);
    const size_t old_size = block_buf_.size();
    block_buf_.resize(old_size + trailer_bytes);
    std::byte* dst = block_buf_.data() + old_size;

    for (uint32_t r : restarts_)
    {
        const auto rb = coding::encode_fixed(r);
        std::memcpy(dst, rb.data(), rb.size());
        dst += rb.size();
    }
    const auto nrb = coding::encode_fixed(num_restarts);
    std::memcpy(dst, nrb.data(), nrb.size());

    coding::write_buffer(out_, std::span<const std::byte>{block_buf_});
    file_offset_ += block_buf_.size();

    block_buf_.clear();
    restarts_.clear();
    records_since_restart_ = 0;
}

void SstBlockBuilder::finish()
{
    flush_block();
}

// ============================================================================
// ShardedBlockCache & FdCache
// ============================================================================

void mini_kv_store::ShardedBlockCache::configure(size_t total_bytes)
{
    if (total_bytes == 0)
    {
        enabled = false;
        return;
    }
    enabled = true;
    const size_t per_shard = std::max<size_t>(total_bytes / kNumShards, 4096);
    for (auto& shard : shards)
    {
        shard.max_bytes = per_shard;
    }
}

#ifndef _WIN32
mini_kv_store::CachedFd::~CachedFd()
{
    if (fd >= 0) ::close(fd);
}

std::shared_ptr<mini_kv_store::CachedFd> mini_kv_store::FdCache::get_or_open(
    uint64_t sst_id, const std::filesystem::path& path)
{
    if (capacity == 0)
    {
        const int fd = ::open(path.c_str(), O_RDONLY);
        if (fd < 0) return nullptr;
        return std::make_shared<CachedFd>(fd);
    }

    {
        std::lock_guard lock(mtx);
        if (const auto it = map.find(sst_id); it != map.end())
        {
            lru.splice(lru.begin(), lru, it->second);
            return it->second->second;
        }
    }

    const int fd = ::open(path.c_str(), O_RDONLY);
    if (fd < 0) return nullptr;
    auto created = std::make_shared<CachedFd>(fd);

    std::lock_guard lock(mtx);
    if (const auto it = map.find(sst_id); it != map.end())
    {
        lru.splice(lru.begin(), lru, it->second);
        return it->second->second;
    }
    if (lru.size() >= capacity)
    {
        map.erase(lru.back().first);
        lru.pop_back();
    }
    lru.emplace_front(sst_id, created);
    map[sst_id] = lru.begin();
    return created;
}

void mini_kv_store::FdCache::evict(uint64_t sst_id)
{
    std::lock_guard lock(mtx);
    if (const auto it = map.find(sst_id); it != map.end())
    {
        lru.erase(it->second);
        map.erase(it);
    }
}
#endif

// ============================================================================
// Lifecycle: Constructor, Destructor, Close, Flush
// ============================================================================

mini_kv_store::mini_kv_store(CompactionType compaction_type)
    : mini_kv_store(Options{.compaction_type = compaction_type})
{
}

mini_kv_store::mini_kv_store(Options options)
    : options_(std::move(options)),
      db_dir_(options_.db_dir.empty() ? std::filesystem::path(".") : options_.db_dir),
      data_(std::make_shared<mem_table>(compute_arena_hint(options_.memtable_size_threshold))),
      memtable_size_threshold_(options_.memtable_size_threshold),
      compaction_type_(options_.compaction_type)
{
    std::filesystem::create_directories(db_dir_);
    block_cache_.configure(options_.block_cache_bytes);
#ifndef _WIN32
    fd_cache_.capacity = options_.fd_cache_capacity;
#endif

    auto init_ver = std::make_shared<Version>();
    init_ver->levels.resize(std::max<size_t>(options_.num_levels, 2));
    current_version_ = std::move(init_ver);

    if (compaction_type_ == CompactionType::kLeveled)
    {
        compaction_strategy_ = std::make_unique<LeveledCompaction>();
    }
    else
    {
        compaction_strategy_ = std::make_unique<SizeTieredCompaction>();
    }

    load_manifest_and_rebuild_cache();
    replay_wal_files();

    active_wal_id_ = next_wal_id_.fetch_add(1, std::memory_order_relaxed);
    data_->set_wal_id(active_wal_id_);
    open_wal_segment(active_wal_id_);
    publish_super_version();

    bg_thread_ = std::thread(&mini_kv_store::background_compaction_routine, this);
}

mini_kv_store::~mini_kv_store()
{
    try
    {
        close();
    }
    catch (...)
    {
        // WAL remains on disk for recovery.
    }
}

void mini_kv_store::close()
{
    std::unique_lock lifecycle_lock(lifecycle_mutex_);
    if (closed_.load(std::memory_order_acquire)) return;

    uint64_t empty_trailing_wal_id = 0;
    {
        std::lock_guard write_lock(write_mutex_);
        std::shared_ptr<mem_table> active;
        {
            std::lock_guard active_lock(active_mtx_);
            active = data_;
            if (active && active->approximate_memory_usage() != 0)
            {
                data_.reset();
            }
            else
            {
                empty_trailing_wal_id = active_wal_id_;
            }
        }
        if (active && active->approximate_memory_usage() != 0)
        {
            std::lock_guard lock(bg_mutex_);
            bg_queue_.push_back(std::move(active));
            ++submitted_flush_seq_;
        }
    }

    closed_.store(true, std::memory_order_release);
    publish_super_version();
    {
        std::lock_guard lock(bg_mutex_);
        stop_bg_thread_ = true;
    }
    bg_cv_.notify_all();
    flush_done_cv_.notify_all();
    if (bg_thread_.joinable()) bg_thread_.join();

    {
        std::lock_guard wal_lock(wal_mutex_);
        close_wal_segment();
    }

    if (bg_error_) std::rethrow_exception(bg_error_);

    if (empty_trailing_wal_id != 0)
    {
        std::error_code ec;
        std::filesystem::remove(generate_wal_path(empty_trailing_wal_id), ec);
    }
    if (pending_legacy_wal_cleanup_id_ != 0)
    {
        std::error_code ec;
        std::filesystem::remove(db_dir_ / "wal.log", ec);
        pending_legacy_wal_cleanup_id_ = 0;
    }
}

void mini_kv_store::flush()
{
    std::shared_lock lifecycle_lock(lifecycle_mutex_);
    if (closed_.load(std::memory_order_acquire)) throw std::runtime_error("Store is closed");

    uint64_t target_seq = 0;
    {
        std::lock_guard write_lock(write_mutex_);
        {
            std::lock_guard bg_lock(bg_mutex_);
            if (bg_error_) std::rethrow_exception(bg_error_);
        }
        std::shared_ptr<mem_table> active;
        {
            std::lock_guard active_lock(active_mtx_);
            active = data_;
        }
        if (active && active->approximate_memory_usage() > 0)
        {
            rotate_memtable_locked();
        }
        std::lock_guard bg_lock(bg_mutex_);
        target_seq = submitted_flush_seq_;
    }

    std::unique_lock bg_lock(bg_mutex_);
    flush_done_cv_.wait(bg_lock, [this, target_seq]
    {
        return completed_flush_seq_ >= target_seq || bg_error_ != nullptr || stop_bg_thread_.load();
    });
    if (bg_error_) std::rethrow_exception(bg_error_);
}

std::shared_ptr<const Version> mini_kv_store::snapshot_version() const
{
    std::shared_lock lock(version_mutex_);
    return current_version_;
}

void mini_kv_store::publish_super_version()
{
    std::array<std::shared_ptr<const SuperVersion>, kReaderStripes> retired_svs;
    {
        std::lock_guard pub_lock(sv_publish_mtx_);
        std::shared_ptr<SuperVersion> next_sv = std::make_shared<SuperVersion>();
        {
            std::lock_guard lock(active_mtx_);
            next_sv->active = data_;
        }
        {
            std::lock_guard lock(bg_mutex_);
            next_sv->immutables.reserve(bg_queue_.size());
            for (const auto& m : std::ranges::reverse_view(bg_queue_))
            {
                next_sv->immutables.push_back(m);
            }
        }
        {
            std::shared_lock lock(version_mutex_);
            next_sv->version = current_version_;
        }
        next_sv->closed = closed_.load(std::memory_order_acquire);

        for (size_t i = 0; i < kReaderStripes; ++i)
        {
            std::unique_lock stripe_lock(reader_stripes_[i].mtx);
            retired_svs[i] = std::move(reader_stripes_[i].sv);
            reader_stripes_[i].sv = next_sv;
        }
    }
    // retired_svs drop outside all stripe locks.
}

void mini_kv_store::publish_version_locked(std::shared_ptr<const Version> new_version,
                                           const std::vector<std::shared_ptr<const TableMeta>>& retired_tables)
{
    std::shared_ptr<const Version> old_version;
    {
        std::unique_lock lock(version_mutex_);
        old_version = std::move(current_version_);
        current_version_ = std::move(new_version);
    }
    for (const auto& old_meta : retired_tables)
    {
        if (old_meta)
        {
            old_meta->obsolete.store(true, std::memory_order_release);
#ifndef _WIN32
            fd_cache_.evict(old_meta->sst_id);
#endif
        }
    }
    publish_super_version();
    old_version.reset();
}

// ============================================================================
// Read & Write Path
// ============================================================================

std::string mini_kv_store::get(const std::string_view key) const
{
    const size_t sid = current_thread_stripe();
    std::shared_lock stripe_lock(reader_stripes_[sid].mtx);
    const SuperVersion* sv = reader_stripes_[sid].sv.get();
    if (!sv || sv->closed) throw std::runtime_error("Store is closed");
    hot_stats_[sid].gets.fetch_add(1, std::memory_order_relaxed);

    // 1. Lock-free active MemTable lookup
    if (sv->active)
    {
        auto [status, value] = sv->active->get(key);
        if (status == SearchStatus::kFoundValue) return value;
        if (status == SearchStatus::kFoundDeletion) return "";
    }

    // 2. Immutable MemTables (newest-to-oldest)
    for (const auto& imm : sv->immutables)
    {
        auto [status, value] = imm->get(key);
        if (status == SearchStatus::kFoundValue) return value;
        if (status == SearchStatus::kFoundDeletion) return "";
    }

    // 3. Immutable Version SSTable search
    const Version* ver = sv->version.get();
    if (!ver || ver->levels.empty()) return "";

    for (const auto& meta : std::ranges::reverse_view(ver->levels[0]))
    {
        if (meta->sparse_index.empty()) continue;
        if (key < meta->min_key || key > meta->max_key)
        {
            hot_stats_[sid].range_pruned.fetch_add(1, std::memory_order_relaxed);
            continue;
        }
        if (!may_exist_in_meta(*meta, key, sid)) continue;
        auto disk_result = search_in_sstable_meta(key, *meta, sid);
        if (disk_result.status == SearchStatus::FNotOpen) throw std::runtime_error("Cannot read referenced SST");
        if (disk_result.status == SearchStatus::kFoundValue) return disk_result.value;
        if (disk_result.status == SearchStatus::kFoundDeletion) return "";
    }

    for (size_t lvl = 1; lvl < ver->levels.size(); ++lvl)
    {
        const auto& level_tables = ver->levels[lvl];
        if (level_tables.empty()) continue;

        if (compaction_type_ == CompactionType::kSizeTiered)
        {
            for (const auto& meta : std::ranges::reverse_view(level_tables))
            {
                if (meta->sparse_index.empty()) continue;
                if (key < meta->min_key || key > meta->max_key)
                {
                    hot_stats_[sid].range_pruned.fetch_add(1, std::memory_order_relaxed);
                    continue;
                }
                if (!may_exist_in_meta(*meta, key, sid)) continue;
                auto disk_result = search_in_sstable_meta(key, *meta, sid);
                if (disk_result.status == SearchStatus::FNotOpen) throw std::runtime_error("Cannot read referenced SST");
                if (disk_result.status == SearchStatus::kFoundValue) return disk_result.value;
                if (disk_result.status == SearchStatus::kFoundDeletion) return "";
            }
        }
        else
        {
            auto it = std::upper_bound(level_tables.begin(), level_tables.end(), key,
                [](const std::string_view k, const std::shared_ptr<const TableMeta>& m)
                {
                    return k < m->min_key;
                });
            if (it != level_tables.begin())
            {
                const auto& meta = *(it - 1);
                if (key <= meta->max_key)
                {
                    if (!may_exist_in_meta(*meta, key, sid)) continue;
                    auto disk_result = search_in_sstable_meta(key, *meta, sid);
                    if (disk_result.status == SearchStatus::FNotOpen) throw std::runtime_error("Cannot read referenced SST");
                    if (disk_result.status == SearchStatus::kFoundValue) return disk_result.value;
                    if (disk_result.status == SearchStatus::kFoundDeletion) return "";
                }
                else
                {
                    hot_stats_[sid].range_pruned.fetch_add(1, std::memory_order_relaxed);
                }
            }
        }
    }

    return "";
}

void mini_kv_store::rotate_memtable_locked()
{
    auto replacement = std::make_shared<mem_table>(compute_arena_hint(memtable_size_threshold_));
    const uint64_t new_wal_id = next_wal_id_.fetch_add(1, std::memory_order_acq_rel);
    {
        std::lock_guard wal_lock(wal_mutex_);
        close_wal_segment();
        open_wal_segment(new_wal_id);
    }
    active_wal_id_ = new_wal_id;
    replacement->set_wal_id(new_wal_id);

    std::shared_ptr<mem_table> frozen;
    {
        std::lock_guard active_lock(active_mtx_);
        frozen = std::move(data_);
        data_ = std::move(replacement);
    }
    {
        std::lock_guard bg_lock(bg_mutex_);
        bg_queue_.push_back(std::move(frozen));
        ++submitted_flush_seq_;
    }
    publish_super_version();
    bg_cv_.notify_one();
}

void mini_kv_store::maybe_wait_for_backpressure_locked()
{
    const size_t max_imm = std::max<size_t>(options_.max_immutable_memtables, 1);
    const size_t l0_stop = std::max<size_t>(options_.l0_stop_writes_trigger, 4);

    auto need_stall = [&]()
    {
        if (stop_bg_thread_.load() || bg_error_ != nullptr) return false;
        if (bg_queue_.size() >= max_imm) return true;
        if (compaction_type_ == CompactionType::kLeveled)
        {
            const auto ver = snapshot_version();
            if (ver && !ver->levels.empty() && ver->levels[0].size() >= l0_stop)
            {
                compaction_requested_.store(true, std::memory_order_release);
                return true;
            }
        }
        return false;
    };

    std::unique_lock bg_lock(bg_mutex_);
    if (need_stall())
    {
        stats_.write_stalls.fetch_add(1, std::memory_order_relaxed);
        bg_cv_.notify_one();
        flush_done_cv_.wait(bg_lock, [&]() { return !need_stall(); });
    }
}

void mini_kv_store::apply_mutation(OperationType type, std::string_view key, std::string_view value)
{
    std::shared_lock lifecycle_lock(lifecycle_mutex_);
    if (closed_.load(std::memory_order_acquire)) throw std::runtime_error("Store is closed");

    std::lock_guard write_lock(write_mutex_);
    {
        std::lock_guard bg_lock(bg_mutex_);
        if (bg_error_) std::rethrow_exception(bg_error_);
    }

    std::shared_ptr<mem_table> active;
    {
        std::lock_guard active_lock(active_mtx_);
        active = data_;
    }

    if (active->approximate_memory_usage() >= memtable_size_threshold_)
    {
        maybe_wait_for_backpressure_locked();
        {
            std::lock_guard bg_lock(bg_mutex_);
            if (bg_error_) std::rethrow_exception(bg_error_);
        }
        rotate_memtable_locked();
        {
            std::lock_guard active_lock(active_mtx_);
            active = data_;
        }
    }

    const uint64_t seq = current_seq_.fetch_add(1, std::memory_order_relaxed) & 0x00FFFFFFFFFFFFFFULL;
    append_to_wal(type, seq, key, value);
    const size_t sid = current_thread_stripe();
    if (type == OperationType::kValue)
    {
        active->insert_record(key, seq, value);
        hot_stats_[sid].puts.fetch_add(1, std::memory_order_relaxed);
        hot_stats_[sid].logical_bytes_written.fetch_add(key.size() + value.size(), std::memory_order_relaxed);
    }
    else
    {
        active->insert_tombstone(key, seq);
        hot_stats_[sid].erases.fetch_add(1, std::memory_order_relaxed);
        hot_stats_[sid].logical_bytes_written.fetch_add(key.size(), std::memory_order_relaxed);
    }
}

void mini_kv_store::put(const std::string_view key, const std::string_view value)
{
    apply_mutation(OperationType::kValue, key, value);
}

void mini_kv_store::erase(const std::string_view key)
{
    apply_mutation(OperationType::kDeletion, key, "");
}

EngineStats mini_kv_store::get_stats() const
{
    EngineStats s;
    for (const auto& st : hot_stats_)
    {
        s.puts += st.puts.load(std::memory_order_relaxed);
        s.erases += st.erases.load(std::memory_order_relaxed);
        s.gets += st.gets.load(std::memory_order_relaxed);
        s.logical_bytes_written += st.logical_bytes_written.load(std::memory_order_relaxed);
        s.wal_bytes_written += st.wal_bytes_written.load(std::memory_order_relaxed);
        s.cache_hits += st.cache_hits.load(std::memory_order_relaxed);
        s.cache_misses += st.cache_misses.load(std::memory_order_relaxed);
        s.bloom_checks += st.bloom_checks.load(std::memory_order_relaxed);
        s.bloom_rejections += st.bloom_rejections.load(std::memory_order_relaxed);
        s.range_pruned += st.range_pruned.load(std::memory_order_relaxed);
        s.sst_disk_reads += st.sst_disk_reads.load(std::memory_order_relaxed);
    }
    s.flush_bytes_written = stats_.flush_bytes_written.load(std::memory_order_relaxed);
    s.compaction_bytes_read = stats_.compaction_bytes_read.load(std::memory_order_relaxed);
    s.compaction_bytes_written = stats_.compaction_bytes_written.load(std::memory_order_relaxed);
    s.flushes_completed = stats_.flushes_completed.load(std::memory_order_relaxed);
    s.compactions_completed = stats_.compactions_completed.load(std::memory_order_relaxed);
    s.write_stalls = stats_.write_stalls.load(std::memory_order_relaxed);

    const auto ver = snapshot_version();
    if (ver)
    {
        s.level_file_counts.resize(ver->levels.size(), 0);
        s.level_byte_sizes.resize(ver->levels.size(), 0);
        for (size_t i = 0; i < ver->levels.size(); ++i)
        {
            s.level_file_counts[i] = ver->levels[i].size();
            for (const auto& meta : ver->levels[i])
            {
                s.level_byte_sizes[i] += meta->file_size;
                s.live_sst_bytes += meta->file_size;
            }
        }
    }
    return s;
}

// ============================================================================
// Write-Ahead Log (Segmented + CRC32 + SyncMode)
// ============================================================================

void mini_kv_store::open_wal_segment(uint64_t wal_id)
{
    const auto path = generate_wal_path(wal_id);
#ifdef _WIN32
    const bool existed = std::filesystem::exists(path) && std::filesystem::file_size(path) >= 8;
    wal_file_.open(path, std::ios::app | std::ios::binary);
    if (!wal_file_.is_open())
    {
        throw std::runtime_error("Fatal: Unable to establish WAL physical pipe");
    }
    if (!existed)
    {
        coding::write_buffer(wal_file_, std::span<const uint8_t>{kWalMagic});
        coding::write_raw(wal_file_, kWalVersion);
        wal_file_.flush();
        if (!wal_file_) throw std::runtime_error("Cannot write WAL header");
    }
#else
    wal_fd_ = ::open(path.c_str(), O_WRONLY | O_CREAT | O_APPEND, 0644);
    if (wal_fd_ < 0)
    {
        throw std::runtime_error("Fatal: Unable to open WAL segment: " + path.string());
    }
    struct stat st{};
    if (::fstat(wal_fd_, &st) != 0)
    {
        ::close(wal_fd_);
        wal_fd_ = -1;
        throw std::runtime_error("Fatal: Unable to stat WAL segment");
    }
    if (st.st_size == 0)
    {
        std::array<std::byte, 8> hdr{};
        std::memcpy(hdr.data(), kWalMagic.data(), 4);
        const auto ver = coding::encode_fixed(kWalVersion);
        std::memcpy(hdr.data() + 4, ver.data(), 4);
        write_all_fd(wal_fd_, hdr);
        if (options_.wal_sync == SyncMode::kFsync)
        {
            fsync_fd_strict(wal_fd_);
            fsync_dir_path(db_dir_);
        }
    }
#endif
}

void mini_kv_store::close_wal_segment()
{
#ifdef _WIN32
    if (wal_file_.is_open())
    {
        wal_file_.flush();
        if (!wal_file_) throw std::runtime_error("Cannot flush WAL during close");
        wal_file_.close();
    }
#else
    if (wal_fd_ >= 0)
    {
        if (options_.wal_sync == SyncMode::kFsync)
        {
            fsync_fd_strict(wal_fd_);
        }
        if (::close(wal_fd_) != 0)
        {
            wal_fd_ = -1;
            throw std::runtime_error("Cannot close WAL segment");
        }
        wal_fd_ = -1;
    }
#endif
}

void mini_kv_store::append_to_wal(OperationType type, uint64_t seq,
                                  const std::string_view key, const std::string_view value)
{
    std::lock_guard wal_lock(wal_mutex_);

    const uint32_t key_size = static_cast<uint32_t>(key.size());
    const uint32_t value_size = static_cast<uint32_t>(value.size());
    constexpr size_t kCrcSize = sizeof(uint32_t);
    constexpr size_t kFixedPayload = sizeof(uint8_t) + sizeof(uint64_t) + sizeof(uint32_t) + sizeof(uint32_t);
    const size_t total_size = kCrcSize + kFixedPayload + key_size + value_size;

    wal_scratch_buf_.resize(total_size);
    std::byte* dst = wal_scratch_buf_.data() + kCrcSize;

    const auto t = static_cast<uint8_t>(type);
    std::memcpy(dst, &t, sizeof(t));
    dst += sizeof(t);

    const auto seq_bytes = coding::encode_fixed(seq);
    std::memcpy(dst, seq_bytes.data(), seq_bytes.size());
    dst += seq_bytes.size();

    const auto klen_bytes = coding::encode_fixed(key_size);
    std::memcpy(dst, klen_bytes.data(), klen_bytes.size());
    dst += klen_bytes.size();

    if (key_size > 0)
    {
        std::memcpy(dst, key.data(), key_size);
        dst += key_size;
    }

    const auto vlen_bytes = coding::encode_fixed(value_size);
    std::memcpy(dst, vlen_bytes.data(), vlen_bytes.size());
    dst += vlen_bytes.size();

    if (value_size > 0)
    {
        std::memcpy(dst, value.data(), value_size);
    }

    const uint32_t crc = coding::crc32(std::span<const std::byte>{wal_scratch_buf_}.subspan(kCrcSize));
    const auto crc_bytes = coding::encode_fixed(crc);
    std::memcpy(wal_scratch_buf_.data(), crc_bytes.data(), crc_bytes.size());

#ifdef _WIN32
    coding::write_buffer(wal_file_, std::span<const std::byte>{wal_scratch_buf_});
    if (options_.wal_sync != SyncMode::kNone) wal_file_.flush();
    if (!wal_file_) throw std::runtime_error("WAL append failed");
#else
    write_all_fd(wal_fd_, wal_scratch_buf_);
    if (options_.wal_sync == SyncMode::kFsync)
    {
        fsync_fd_strict(wal_fd_);
    }
#endif

    hot_stats_[current_thread_stripe()].wal_bytes_written.fetch_add(total_size, std::memory_order_relaxed);
}

void mini_kv_store::replay_wal_files()
{
    const auto legacy_wal = db_dir_ / "wal.log";
    if (std::filesystem::exists(legacy_wal))
    {
        replay_legacy_wal(legacy_wal);
    }

    std::vector<std::pair<uint64_t, std::filesystem::path>> segments;
    std::error_code ec;
    for (const auto& entry : std::filesystem::directory_iterator(db_dir_, ec))
    {
        if (!entry.is_regular_file()) continue;
        uint64_t wal_id = 0;
        if (parse_wal_filename_id(entry.path(), wal_id))
        {
            segments.emplace_back(wal_id, entry.path());
        }
    }
    std::sort(segments.begin(), segments.end(),
              [](const auto& a, const auto& b) { return a.first < b.first; });

    for (const auto& [wal_id, path] : segments)
    {
        if (wal_id >= next_wal_id_.load(std::memory_order_relaxed))
        {
            next_wal_id_.store(wal_id + 1, std::memory_order_relaxed);
        }
        if (wal_id <= max_flushed_wal_id_)
        {
            std::filesystem::remove(path, ec);
            continue;
        }
        replay_segmented_wal(path, wal_id);
    }

    if (std::filesystem::exists(legacy_wal) && std::filesystem::file_size(legacy_wal, ec) > 0)
    {
        pending_legacy_wal_cleanup_id_ = next_wal_id_.load(std::memory_order_relaxed);
    }
    else if (std::filesystem::exists(legacy_wal))
    {
        std::filesystem::remove(legacy_wal, ec);
    }
}

void mini_kv_store::replay_segmented_wal(const std::filesystem::path& path, uint64_t /*wal_id*/)
{
    std::ifstream wal_in(path, std::ios::binary);
    if (!wal_in) throw std::runtime_error("Cannot open WAL segment for recovery: " + path.string());
    const uint64_t wal_size = std::filesystem::file_size(path);
    if (wal_size < 8)
    {
        wal_in.close();
        std::filesystem::resize_file(path, 0);
        return;
    }

    std::array<std::byte, 8> hdr{};
    if (!coding::read_buffer(wal_in, std::span<std::byte>{hdr}))
    {
        throw std::runtime_error("Cannot read WAL header: " + path.string());
    }
    if (std::memcmp(hdr.data(), kWalMagic.data(), 4) != 0)
    {
        throw std::runtime_error("Invalid WAL magic in segment: " + path.string());
    }
    const uint32_t version = coding::decode_fixed<uint32_t>(std::span<const std::byte, 4>{hdr.data() + 4, 4});
    if (version != kWalVersion)
    {
        throw std::runtime_error("Unsupported WAL version in segment: " + path.string());
    }

    uint64_t valid_size = 8;
    std::vector<std::byte> payload_buf;
    constexpr uint64_t kRecordHeader = sizeof(uint32_t) + sizeof(uint8_t) + sizeof(uint64_t) +
                                       sizeof(uint32_t) + sizeof(uint32_t);

    while (valid_size < wal_size)
    {
        const uint64_t remaining = wal_size - valid_size;
        if (remaining < kRecordHeader) break;

        uint32_t crc_stored = 0;
        uint8_t type_raw = 0;
        uint64_t seq = 0;
        uint32_t key_size = 0;
        uint32_t value_size = 0;

        if (!coding::read_raw(wal_in, crc_stored) ||
            !coding::read_raw(wal_in, type_raw) ||
            !coding::read_raw(wal_in, seq) ||
            !coding::read_raw(wal_in, key_size))
        {
            break;
        }
        if (type_raw != static_cast<uint8_t>(OperationType::kValue) &&
            type_raw != static_cast<uint8_t>(OperationType::kDeletion))
        {
            break;
        }
        if (key_size > remaining - kRecordHeader) break;

        std::string key = coding::read_slice(wal_in, key_size);
        if (!wal_in || !coding::read_raw(wal_in, value_size)) break;
        if (value_size > remaining - kRecordHeader - key_size) break;

        std::string value = coding::read_slice(wal_in, value_size);
        if (!wal_in) break;

        const size_t payload_len = (kRecordHeader - sizeof(uint32_t)) + key_size + value_size;
        payload_buf.resize(payload_len);
        std::byte* p = payload_buf.data();
        std::memcpy(p, &type_raw, sizeof(type_raw));
        p += sizeof(type_raw);
        const auto seq_b = coding::encode_fixed(seq);
        std::memcpy(p, seq_b.data(), seq_b.size());
        p += seq_b.size();
        const auto k_b = coding::encode_fixed(key_size);
        std::memcpy(p, k_b.data(), k_b.size());
        p += k_b.size();
        if (key_size > 0)
        {
            std::memcpy(p, key.data(), key_size);
            p += key_size;
        }
        const auto v_b = coding::encode_fixed(value_size);
        std::memcpy(p, v_b.data(), v_b.size());
        p += v_b.size();
        if (value_size > 0)
        {
            std::memcpy(p, value.data(), value_size);
        }

        const uint32_t crc_calc = coding::crc32(payload_buf);
        if (crc_calc != crc_stored)
        {
            break;
        }

        if (type_raw == static_cast<uint8_t>(OperationType::kValue))
        {
            data_->insert_record(key, seq, value);
        }
        else
        {
            data_->insert_tombstone(key, seq);
        }

        if (seq >= current_seq_.load(std::memory_order_relaxed))
        {
            current_seq_.store(seq + 1, std::memory_order_relaxed);
        }
        valid_size += kRecordHeader + key_size + value_size;
    }

    wal_in.close();
    if (valid_size != wal_size)
    {
        std::filesystem::resize_file(path, valid_size);
    }
}

void mini_kv_store::replay_legacy_wal(const std::filesystem::path& wal_path)
{
    std::ifstream wal_in(wal_path, std::ios::binary);
    if (!wal_in) throw std::runtime_error("Cannot open WAL for recovery");
    const uint64_t wal_size = std::filesystem::file_size(wal_path);
    uint64_t valid_size = 0;
    while (valid_size < wal_size)
    {
        const uint64_t remaining = wal_size - valid_size;
        constexpr uint64_t fixed_bytes = sizeof(uint8_t) + sizeof(uint64_t) + sizeof(uint32_t) + sizeof(uint32_t);
        if (remaining < fixed_bytes) break;
        uint8_t type_raw = 0;
        uint64_t seq = 0;
        uint32_t key_size = 0, value_size = 0;
        if (!coding::read_raw(wal_in, type_raw) ||
            !coding::read_raw(wal_in, seq) ||
            !coding::read_raw(wal_in, key_size)) break;
        uint64_t consumed = sizeof(type_raw) + sizeof(seq) + sizeof(key_size);
        if (key_size > remaining - consumed - sizeof(value_size)) break;
        std::string key = coding::read_slice(wal_in, key_size);
        if (!wal_in || !coding::read_raw(wal_in, value_size)) break;
        consumed += key_size + sizeof(value_size);
        if (value_size > remaining - consumed) break;
        std::string value = coding::read_slice(wal_in, value_size);
        if (!wal_in || (type_raw != static_cast<uint8_t>(OperationType::kValue) &&
                        type_raw != static_cast<uint8_t>(OperationType::kDeletion))) break;
        if (type_raw == static_cast<uint8_t>(OperationType::kValue))
            data_->insert_record(key, seq, value);
        else
            data_->insert_tombstone(key, seq);
        if (seq >= current_seq_.load(std::memory_order_relaxed))
            current_seq_.store(seq + 1, std::memory_order_relaxed);
        valid_size += consumed + value_size;
    }
    wal_in.close();
    if (valid_size != wal_size) std::filesystem::resize_file(wal_path, valid_size);
}

void mini_kv_store::cleanup_flushed_wals(uint64_t flushed_wal_id)
{
    std::error_code ec;
    for (const auto& entry : std::filesystem::directory_iterator(db_dir_, ec))
    {
        if (!entry.is_regular_file()) continue;
        uint64_t id = 0;
        if (parse_wal_filename_id(entry.path(), id) && id <= flushed_wal_id)
        {
            std::filesystem::remove(entry.path(), ec);
        }
    }
    if (pending_legacy_wal_cleanup_id_ != 0 && flushed_wal_id >= pending_legacy_wal_cleanup_id_)
    {
        std::filesystem::remove(db_dir_ / "wal.log", ec);
        pending_legacy_wal_cleanup_id_ = 0;
    }
}

// ============================================================================
// Background Flush & Compaction Thread
// ============================================================================

void mini_kv_store::background_compaction_routine()
{
    while (true)
    {
        std::shared_ptr<mem_table> imm_to_flush;
        bool run_compaction = false;
        {
            std::unique_lock lock(bg_mutex_);
            bg_cv_.wait(lock, [this]
            {
                return stop_bg_thread_ || !bg_queue_.empty() || compaction_requested_.load(std::memory_order_acquire);
            });

            if (stop_bg_thread_ && bg_queue_.empty())
                return;

            if (!bg_queue_.empty())
            {
                imm_to_flush = bg_queue_.front();
            }
            else if (compaction_requested_.exchange(false, std::memory_order_acq_rel))
            {
                run_compaction = true;
            }
        }

        if (imm_to_flush)
        {
            try
            {
                flush_imm_to_sstable(imm_to_flush);
            }
            catch (...)
            {
                {
                    std::lock_guard lock(bg_mutex_);
                    bg_error_ = std::current_exception();
                }
                flush_done_cv_.notify_all();
                return;
            }

            {
                std::unique_lock lock(bg_mutex_);
                bg_queue_.pop_front();
                ++completed_flush_seq_;
            }
            publish_super_version();
            flush_done_cv_.notify_all();
            run_compaction = true;
        }

        if (run_compaction)
        {
            try
            {
                compaction_strategy_->compact(this);
            }
            catch (...)
            {
                {
                    std::lock_guard lock(bg_mutex_);
                    bg_error_ = std::current_exception();
                }
                flush_done_cv_.notify_all();
                return;
            }
            flush_done_cv_.notify_all();
        }
    }
}

void mini_kv_store::write_sst_trailer(std::ofstream& sst_file,
                                      uint64_t index_offset,
                                      const std::vector<IndexRecord>& sparse_index,
                                      const std::vector<uint8_t>& bloom_data,
                                      std::string_view min_key,
                                      std::string_view max_key,
                                      uint64_t max_seq)
{
    for (const auto& [idx_key, idx_offset] : sparse_index)
    {
        uint32_t k_size = static_cast<uint32_t>(idx_key.size());
        coding::write_raw(sst_file, k_size);
        coding::write_slice(sst_file, idx_key);
        coding::write_raw(sst_file, idx_offset);
    }

    const uint64_t bloom_offset = static_cast<uint64_t>(sst_file.tellp());
    coding::write_buffer(sst_file, std::span<const uint8_t>{bloom_data});

    const uint64_t meta_offset = static_cast<uint64_t>(sst_file.tellp());
    const uint32_t min_klen = static_cast<uint32_t>(min_key.size());
    const uint32_t max_klen = static_cast<uint32_t>(max_key.size());
    coding::write_raw(sst_file, min_klen);
    coding::write_slice(sst_file, min_key);
    coding::write_raw(sst_file, max_klen);
    coding::write_slice(sst_file, max_key);
    coding::write_raw(sst_file, max_seq);

    // 32-byte v3 Footer
    coding::write_raw(sst_file, index_offset);
    coding::write_raw(sst_file, bloom_offset);
    coding::write_raw(sst_file, meta_offset);
    coding::write_raw(sst_file, kSstV3Magic);
}

void mini_kv_store::flush_imm_to_sstable(const std::shared_ptr<mem_table>& imm_to_flush)
{
    if (!imm_to_flush) return;

    uint64_t sst_id = next_sst_id_.fetch_add(1, std::memory_order_relaxed);
    std::string sst_path = generate_sst_filename(sst_id);

    std::ofstream sst_file(sst_path, std::ios::binary | std::ios::trunc);
    if (!sst_file.is_open()) throw std::runtime_error("Cannot open SST for flush");

    const size_t block_size = std::max<size_t>(options_.block_size, 512);
    const size_t restart_interval = std::max<size_t>(options_.block_restart_interval, 1);
    SstBlockBuilder builder(sst_file, block_size, restart_interval);

    for (auto it = imm_to_flush->begin(); it != imm_to_flush->end(); ++it)
    {
        auto view = *it;
        builder.add_raw_record(view.key, view.seq, it.raw_payload());
    }
    builder.finish();

    if (builder.empty())
    {
        sst_file.close();
        std::error_code ec;
        std::filesystem::remove(sst_path, ec);
        return;
    }

    const uint64_t index_block_offset = builder.data_bytes_written();
    auto sparse_index = builder.take_sparse_index();
    auto bloom_keys = builder.take_bloom_keys();
    std::vector<uint8_t> bloom_data = generate_bloom_filter(bloom_keys);

    write_sst_trailer(
        sst_file,
        index_block_offset,
        sparse_index,
        bloom_data,
        builder.min_key(),
        builder.max_key(),
        builder.max_seq());

    sst_file.flush();
    if (!sst_file) throw std::runtime_error("Cannot write SST during flush");
    const uint64_t total_sst_bytes = static_cast<uint64_t>(sst_file.tellp());
    sst_file.close();
    if (!sst_file) throw std::runtime_error("Cannot close SST after flush");
    sync_file_if_required(sst_path);

    auto meta = std::make_shared<TableMeta>();
    meta->sst_id = sst_id;
    meta->file_size = total_sst_bytes;
    meta->data_end = index_block_offset;
    meta->max_seq = builder.max_seq();
    meta->min_key = builder.min_key();
    meta->max_key = builder.max_key();
    meta->sparse_index = std::move(sparse_index);
    meta->bloom_filter = std::move(bloom_data);
    meta->may_have_cross_block_duplicates = false;
    meta->has_restarts = true;
    meta->uses_double_hash_bloom = true;
    meta->file_path = sst_path;

    uint64_t flushed_wal_id = 0;
    {
        std::unique_lock manifest_lock(manifest_mutex_);
        auto cur_ver = snapshot_version();
        auto next_ver = std::make_shared<Version>(*cur_ver);
        next_ver->levels[0].push_back(meta);

        const uint64_t prev_flushed_wal = max_flushed_wal_id_;
        if (imm_to_flush->wal_id() > max_flushed_wal_id_)
        {
            max_flushed_wal_id_ = imm_to_flush->wal_id();
        }
        try
        {
            save_manifest_for_version(*next_ver);
            flushed_wal_id = max_flushed_wal_id_;
        }
        catch (...)
        {
            max_flushed_wal_id_ = prev_flushed_wal;
            meta->obsolete.store(true, std::memory_order_release);
            throw;
        }
        publish_version_locked(std::move(next_ver), {});
    }

    if (flushed_wal_id != 0)
    {
        cleanup_flushed_wals(flushed_wal_id);
    }
    stats_.flush_bytes_written.fetch_add(total_sst_bytes, std::memory_order_relaxed);
    stats_.flushes_completed.fetch_add(1, std::memory_order_relaxed);
}

// ============================================================================
// SST Scanner (Buffered v3 block reader + v1/v2 compatibility)
// ============================================================================

mini_kv_store::sst_scanner::sst_scanner(const std::string& path)
{
    file_.open(path, std::ios::binary | std::ios::ate);
    if (!file_.is_open()) return;

    const auto sz = static_cast<uint64_t>(file_.tellg());
    if (sz >= 32)
    {
        file_.seekg(-8, std::ios::end);
        uint64_t magic = 0;
        coding::read_raw(file_, magic);
        if (magic == kSstV3Magic)
        {
            is_v3_ = true;
            uint64_t bloom_offset = 0;
            file_.seekg(-32, std::ios::end);
            coding::read_raw(file_, index_offset_);
            coding::read_raw(file_, bloom_offset);

            file_.seekg(index_offset_, std::ios::beg);
            std::vector<uint64_t> starts;
            while (static_cast<uint64_t>(file_.tellg()) < bloom_offset)
            {
                uint32_t k_size = 0;
                if (!coding::read_raw(file_, k_size)) break;
                file_.seekg(static_cast<std::streamoff>(k_size), std::ios::cur);
                uint64_t block_off = 0;
                if (!coding::read_raw(file_, block_off)) break;
                starts.push_back(block_off);
            }
            v3_blocks_.reserve(starts.size());
            for (size_t i = 0; i < starts.size(); ++i)
            {
                const uint64_t end = (i + 1 < starts.size()) ? starts[i + 1] : index_offset_;
                v3_blocks_.emplace_back(starts[i], end);
            }
            load_next_v3_block();
            return;
        }
        if (magic == kSstV2Magic)
        {
            file_.seekg(-32, std::ios::end);
            coding::read_raw(file_, index_offset_);
            file_.seekg(0, std::ios::beg);
            legacy_pos_ = 0;
            return;
        }
    }

    if (sz >= 16)
    {
        file_.seekg(-static_cast<std::streamoff>(sizeof(uint64_t) * 2), std::ios::end);
        coding::read_raw(file_, index_offset_);
        file_.seekg(0, std::ios::beg);
        legacy_pos_ = 0;
    }
}

bool mini_kv_store::sst_scanner::load_next_v3_block()
{
    while (next_block_idx_ < v3_blocks_.size())
    {
        const auto [start, end] = v3_blocks_[next_block_idx_++];
        const uint64_t bsz = end - start;
        if (bsz < sizeof(uint32_t)) continue;
        cur_block_.resize(bsz);
        file_.seekg(start, std::ios::beg);
        if (!coding::read_buffer(file_, std::span{cur_block_})) return false;
        const std::span<const std::byte> sp{cur_block_};
        const uint32_t num_restarts = coding::decode_fixed<uint32_t>(sp.last<sizeof(uint32_t)>());
        const size_t trailer_bytes = (static_cast<size_t>(num_restarts) + 1) * sizeof(uint32_t);
        if (trailer_bytes > bsz) return false;
        cur_records_end_ = bsz - trailer_bytes;
        cur_offset_ = 0;
        if (cur_offset_ < cur_records_end_) return true;
    }
    return false;
}

bool mini_kv_store::sst_scanner::has_next()
{
    if (!file_.is_open()) return false;
    if (is_v3_)
    {
        if (cur_offset_ < cur_records_end_) return true;
        return load_next_v3_block();
    }
    return legacy_pos_ < index_offset_;
}

ParsedRecord mini_kv_store::sst_scanner::next()
{
    if (is_v3_)
    {
        const std::span<const std::byte> buf{cur_block_};
        const auto internal_key_size =
            coding::decode_fixed<uint32_t>(buf.subspan(cur_offset_).first<sizeof(uint32_t)>());
        cur_offset_ += sizeof(uint32_t);

        const uint32_t real_key_size = internal_key_size - static_cast<uint32_t>(sizeof(uint64_t));
        ParsedRecord record;
        record.key.assign(reinterpret_cast<const char*>(buf.data() + cur_offset_), real_key_size);
        cur_offset_ += real_key_size;

        const auto pack = coding::decode_fixed<uint64_t>(buf.subspan(cur_offset_).first<sizeof(uint64_t)>());
        cur_offset_ += sizeof(uint64_t);
        record.type = static_cast<OperationType>(pack & 0xFFU);
        record.seq = pack >> 8U;

        const auto value_size =
            coding::decode_fixed<uint32_t>(buf.subspan(cur_offset_).first<sizeof(uint32_t)>());
        cur_offset_ += sizeof(uint32_t);

        record.value.assign(reinterpret_cast<const char*>(buf.data() + cur_offset_), value_size);
        cur_offset_ += value_size;
        return record;
    }

    ParsedRecord record;
    uint32_t internal_key_size = 0;
    coding::read_raw(file_, internal_key_size);
    const uint32_t real_key_size = internal_key_size - sizeof(uint64_t);
    record.key = coding::read_slice(file_, real_key_size);

    uint64_t pack = 0;
    coding::read_raw(file_, pack);
    record.type = static_cast<OperationType>(pack & 0xFF);
    record.seq = pack >> 8;

    uint32_t value_size = 0;
    coding::read_raw(file_, value_size);
    record.value = coding::read_slice(file_, value_size);
    legacy_pos_ += sizeof(uint32_t) + internal_key_size + sizeof(uint32_t) + value_size;
    return record;
}

// ============================================================================
// Manifest & Metadata Helpers
// ============================================================================

std::string mini_kv_store::generate_sst_filename(uint64_t id) const
{
    std::ostringstream oss;
    oss << std::setfill('0') << std::setw(6) << id << ".sst";
    return (db_dir_ / oss.str()).string();
}

std::filesystem::path mini_kv_store::generate_wal_path(uint64_t id) const
{
    std::ostringstream oss;
    oss << "wal_" << std::setfill('0') << std::setw(6) << id << ".log";
    return db_dir_ / oss.str();
}

std::filesystem::path mini_kv_store::manifest_path() const
{
    return db_dir_ / "MANIFEST";
}

std::filesystem::path mini_kv_store::manifest_tmp_path() const
{
    return db_dir_ / "MANIFEST.tmp";
}

void mini_kv_store::sync_file_if_required(const std::filesystem::path& p) const
{
#ifndef _WIN32
    if (options_.wal_sync == SyncMode::kFsync)
    {
        fsync_file_path(p);
    }
#else
    (void)p;
#endif
}

void mini_kv_store::save_manifest_for_version(const Version& ver) const
{
    const auto tmp_manifest = manifest_tmp_path();
    const auto real_manifest = manifest_path();

    std::ofstream out(tmp_manifest, std::ios::binary | std::ios::trunc);
    if (!out.is_open()) throw std::runtime_error("Cannot open MANIFEST.tmp");

    const uint64_t current_id = next_sst_id_.load(std::memory_order_relaxed);
    coding::write_raw(out, current_id);

    const uint32_t num_levels = static_cast<uint32_t>(ver.levels.size());
    coding::write_raw(out, num_levels);

    for (const auto& level : ver.levels)
    {
        uint32_t num_files = static_cast<uint32_t>(level.size());
        coding::write_raw(out, num_files);
        for (const auto& meta : level)
        {
            coding::write_raw(out, meta->sst_id);
        }
    }

    coding::write_raw(out, kManifestV2Magic);
    const uint64_t seq = current_seq_.load(std::memory_order_relaxed);
    coding::write_raw(out, seq);
    coding::write_raw(out, max_flushed_wal_id_);
    const uint64_t next_wal = next_wal_id_.load(std::memory_order_acquire);
    coding::write_raw(out, next_wal);

    out.flush();
    if (!out) throw std::runtime_error("Cannot write MANIFEST");
    out.close();
    if (!out) throw std::runtime_error("Cannot close MANIFEST");

#ifdef _WIN32
    const auto source = tmp_manifest.wstring();
    const auto target = real_manifest.wstring();
    if (!MoveFileExW(source.c_str(), target.c_str(),
                     MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH))
        throw std::runtime_error("Cannot replace MANIFEST");
#else
    if (options_.wal_sync == SyncMode::kFsync)
    {
        fsync_file_path(tmp_manifest);
    }
    std::filesystem::rename(tmp_manifest, real_manifest);
    if (options_.wal_sync == SyncMode::kFsync)
    {
        fsync_dir_path(db_dir_);
    }
#endif
}

void mini_kv_store::load_manifest_and_rebuild_cache()
{
    const auto mpath = manifest_path();
    if (!std::filesystem::exists(mpath)) return;

    std::ifstream in(mpath, std::ios::binary);
    if (!in.is_open()) return;

    uint64_t loaded_id{1};
    coding::read_raw(in, loaded_id);
    next_sst_id_.store(loaded_id, std::memory_order_relaxed);

    uint32_t num_levels = 0;
    coding::read_raw(in, num_levels);

    std::vector<std::vector<uint64_t>> raw_levels(num_levels);
    for (uint32_t i{0}; i < num_levels; ++i)
    {
        uint32_t num_files = 0;
        coding::read_raw(in, num_files);
        raw_levels[i].resize(num_files);
        for (uint32_t j{0}; j < num_files; ++j)
        {
            coding::read_raw(in, raw_levels[i][j]);
        }
    }

    bool has_v2_meta = false;
    uint64_t magic = 0;
    if (coding::read_raw(in, magic) && magic == kManifestV2Magic)
    {
        uint64_t saved_seq = 0;
        uint64_t saved_flushed_wal = 0;
        uint64_t saved_next_wal = 1;
        if (coding::read_raw(in, saved_seq) &&
            coding::read_raw(in, saved_flushed_wal) &&
            coding::read_raw(in, saved_next_wal))
        {
            current_seq_.store(saved_seq, std::memory_order_relaxed);
            max_flushed_wal_id_ = saved_flushed_wal;
            const uint64_t cur_next_wal = next_wal_id_.load(std::memory_order_relaxed);
            next_wal_id_.store(std::max(cur_next_wal, saved_next_wal), std::memory_order_relaxed);
            has_v2_meta = true;
        }
    }
    in.close();

    auto loaded_ver = std::make_shared<Version>();
    loaded_ver->levels.resize(std::max<size_t>(raw_levels.size(), options_.num_levels));

    for (size_t lvl = 0; lvl < raw_levels.size(); ++lvl)
    {
        for (uint64_t sst_id : raw_levels[lvl])
        {
            std::string sst_path = generate_sst_filename(sst_id);
            std::ifstream sst_file(sst_path, std::ios::binary | std::ios::ate);
            if (!sst_file.is_open()) throw std::runtime_error("MANIFEST references missing SST");

            const uint64_t file_size = static_cast<uint64_t>(sst_file.tellg());
            if (file_size < 16) throw std::runtime_error("MANIFEST references truncated SST");

            bool is_v3_sst = false;
            bool is_v2_sst = false;
            if (file_size >= 32)
            {
                sst_file.seekg(-8, std::ios::end);
                uint64_t tail_magic = 0;
                coding::read_raw(sst_file, tail_magic);
                is_v3_sst = (tail_magic == kSstV3Magic);
                is_v2_sst = (tail_magic == kSstV2Magic);
            }

            uint64_t index_offset = 0;
            uint64_t bloom_offset = 0;
            uint64_t meta_offset = 0;
            uint64_t bloom_end = 0;

            if (is_v3_sst || is_v2_sst)
            {
                sst_file.seekg(-32, std::ios::end);
                coding::read_raw(sst_file, index_offset);
                coding::read_raw(sst_file, bloom_offset);
                coding::read_raw(sst_file, meta_offset);
                if (!sst_file || index_offset > bloom_offset || bloom_offset > meta_offset ||
                    meta_offset > file_size - 32)
                {
                    throw std::runtime_error("Invalid SST footer");
                }
                bloom_end = meta_offset;
            }
            else
            {
                sst_file.seekg(-16, std::ios::end);
                coding::read_raw(sst_file, index_offset);
                coding::read_raw(sst_file, bloom_offset);
                if (!sst_file || index_offset > bloom_offset || bloom_offset > file_size - 16)
                {
                    throw std::runtime_error("Invalid SST footer");
                }
                bloom_end = file_size - 16;
            }

            const uint64_t bloom_size = bloom_end - bloom_offset;
            std::vector<uint8_t> bloom_data(bloom_size);
            sst_file.seekg(bloom_offset, std::ios::beg);
            coding::read_buffer(sst_file, std::span{bloom_data});

            sst_file.seekg(index_offset, std::ios::beg);
            std::vector<IndexRecord> sparse_index;
            while (true)
            {
                const auto position = sst_file.tellg();
                if (position == std::streampos(-1)) throw std::runtime_error("Invalid SST index");
                if (static_cast<uint64_t>(static_cast<std::streamoff>(position)) >= bloom_offset) break;
                uint32_t k_size = 0;
                if (!coding::read_raw(sst_file, k_size)) throw std::runtime_error("Invalid SST index");
                std::string idx_key = coding::read_slice(sst_file, k_size);

                uint64_t block_offset = 0;
                if (!sst_file || !coding::read_raw(sst_file, block_offset))
                    throw std::runtime_error("Invalid SST index");

                sparse_index.emplace_back(std::move(idx_key), block_offset);
            }

            auto meta = std::make_shared<TableMeta>();
            meta->sst_id = sst_id;
            meta->file_size = file_size;
            meta->data_end = index_offset;
            meta->file_path = sst_path;
            meta->bloom_filter = std::move(bloom_data);
            meta->sparse_index = std::move(sparse_index);

            if (is_v3_sst || is_v2_sst)
            {
                sst_file.seekg(meta_offset, std::ios::beg);
                uint32_t min_klen = 0, max_klen = 0;
                if (!coding::read_raw(sst_file, min_klen)) throw std::runtime_error("Invalid SST meta");
                meta->min_key = coding::read_slice(sst_file, min_klen);
                if (!sst_file || !coding::read_raw(sst_file, max_klen)) throw std::runtime_error("Invalid SST meta");
                meta->max_key = coding::read_slice(sst_file, max_klen);
                if (!sst_file || !coding::read_raw(sst_file, meta->max_seq)) throw std::runtime_error("Invalid SST meta");
                meta->may_have_cross_block_duplicates = false;
                meta->has_restarts = is_v3_sst;
                meta->uses_double_hash_bloom = is_v3_sst;

                if (!has_v2_meta && meta->max_seq >= current_seq_.load(std::memory_order_relaxed))
                {
                    current_seq_.store(meta->max_seq + 1, std::memory_order_relaxed);
                }
            }
            else
            {
                meta->may_have_cross_block_duplicates = true;
                meta->has_restarts = false;
                meta->uses_double_hash_bloom = false;
                if (!meta->sparse_index.empty())
                {
                    meta->min_key = meta->sparse_index.front().key;
                    sst_file.seekg(meta->sparse_index.back().offset, std::ios::beg);
                    while (static_cast<uint64_t>(sst_file.tellg()) < index_offset)
                    {
                        uint32_t iks = 0;
                        if (!coding::read_raw(sst_file, iks) || iks < sizeof(uint64_t)) break;
                        const uint32_t rk = iks - sizeof(uint64_t);
                        std::string k = coding::read_slice(sst_file, rk);
                        uint64_t pack = 0;
                        uint32_t vsz = 0;
                        if (!coding::read_raw(sst_file, pack) || !coding::read_raw(sst_file, vsz)) break;
                        sst_file.seekg(static_cast<std::streamoff>(vsz), std::ios::cur);
                        meta->max_key = std::move(k);
                        const uint64_t seq = pack >> 8;
                        if (seq > meta->max_seq) meta->max_seq = seq;
                    }
                }
                if (!has_v2_meta)
                {
                    sst_scanner scanner(sst_path);
                    while (scanner.has_next())
                    {
                        const auto record = scanner.next();
                        if (record.seq >= current_seq_.load(std::memory_order_relaxed))
                            current_seq_.store(record.seq + 1, std::memory_order_relaxed);
                    }
                }
            }

            loaded_ver->levels[lvl].push_back(std::move(meta));
        }
    }

    current_version_ = std::move(loaded_ver);
}

// ============================================================================
// Bloom Filter (Double-Hashing + Legacy FNV fallback)
// ============================================================================

std::pair<uint32_t, uint32_t> mini_kv_store::bloom_double_hash(std::string_view key) noexcept
{
    uint64_t h1 = 0xCBF29CE484222325ULL;
    uint64_t h2 = 0x9E3779B97F4A7C15ULL;
    const size_t n = key.size();
    const char* p = key.data();

    size_t i = 0;
    for (; i + 8 <= n; i += 8)
    {
        uint64_t chunk = 0;
        std::memcpy(&chunk, p + i, 8);
        h1 ^= chunk;
        h1 *= 0x100000001B3ULL;
        h2 = (h2 ^ (chunk * 0xBF58476D1CE4E5B9ULL));
        h2 = (h2 << 27U) | (h2 >> 37U);
    }
    for (; i < n; ++i)
    {
        const uint64_t c = static_cast<uint8_t>(p[i]);
        h1 ^= c;
        h1 *= 0x100000001B3ULL;
        h2 ^= c * 0x9E3779B97F4A7C15ULL;
        h2 = (h2 << 13U) | (h2 >> 51U);
    }

    h1 ^= h1 >> 33U;
    h1 *= 0xFF51AFD7ED558CCDULL;
    h1 ^= h1 >> 33U;

    h2 ^= h2 >> 30U;
    h2 *= 0xC4CEB9FE1A85EC53ULL;
    h2 ^= h2 >> 33U;

    const uint32_t a = static_cast<uint32_t>(h1 ^ (h1 >> 32U));
    const uint32_t b = static_cast<uint32_t>((h2 ^ (h2 >> 32U)) | 1ULL);
    return {a, b};
}

uint32_t mini_kv_store::bloom_hash(std::string_view key, uint32_t seed) noexcept
{
    uint32_t h = seed;
    for (const char c : key)
    {
        h ^= static_cast<uint8_t>(c);
        h *= 0x01000193;
    }
    return h;
}

std::vector<uint8_t> mini_kv_store::generate_bloom_filter(const std::vector<std::string>& keys) const
{
    const size_t bits_per_key = std::max<size_t>(options_.bloom_bits_per_key, 2);
    const size_t num_bits = std::max(keys.size() * bits_per_key, static_cast<size_t>(64));
    const size_t num_bytes = (num_bits + 7) / 8;
    const size_t actual_bits = num_bytes * 8;

    const auto optimal_k = static_cast<uint8_t>(std::clamp<long>(
        std::lround(static_cast<double>(bits_per_key) * 0.693147), 1L, 16L));

    // Reserve +1 trailing byte for optimal_k
    std::vector<uint8_t> filter(num_bytes + 1, 0);
    for (const auto& key : keys)
    {
        auto [h, delta] = bloom_double_hash(key);
        for (uint8_t j = 0; j < optimal_k; ++j)
        {
            const uint32_t bitpos = h % actual_bits;
            filter[bitpos >> 3U] |= static_cast<uint8_t>(1U << (bitpos & 7U));
            h += delta;
        }
    }
    filter.back() = optimal_k;
    return filter;
}

bool mini_kv_store::may_exist_in_meta(const TableMeta& meta, std::string_view key, size_t stripe_idx) const
{
    hot_stats_[stripe_idx].bloom_checks.fetch_add(1, std::memory_order_relaxed);
    const auto& filter = meta.bloom_filter;
    if (filter.empty()) return true;

    if (meta.uses_double_hash_bloom)
    {
        if (filter.size() < 2) return true;
        const uint8_t k = filter.back();
        const size_t num_bits = (filter.size() - 1) * 8;
        auto [h, delta] = bloom_double_hash(key);
        for (uint8_t j = 0; j < k; ++j)
        {
            const uint32_t bitpos = h % num_bits;
            if ((filter[bitpos >> 3U] & (1U << (bitpos & 7U))) == 0)
            {
                hot_stats_[stripe_idx].bloom_rejections.fetch_add(1, std::memory_order_relaxed);
                return false;
            }
            h += delta;
        }
        return true;
    }

    const size_t num_bits = filter.size() * 8;
    constexpr std::array<uint32_t, 3> seeds{0x12345678U, 0x87654321U, 0xABCDEF01U};
    for (const uint32_t seed : seeds)
    {
        const uint32_t h = bloom_hash(key, seed) % num_bits;
        if ((filter[h / 8] & (1 << (h % 8))) == 0)
        {
            hot_stats_[stripe_idx].bloom_rejections.fetch_add(1, std::memory_order_relaxed);
            return false;
        }
    }
    return true;
}

// ============================================================================
// Block Fetch & Point Lookup
// ============================================================================

std::shared_ptr<const std::vector<std::byte>> mini_kv_store::fetch_block(const TableMeta& meta,
                                                                         const uint64_t block_offset,
                                                                         const uint64_t next_offset,
                                                                         const size_t stripe_idx) const
{
    const BlockPos pos{meta.sst_id, block_offset};
    auto& shard = block_cache_.shards[block_cache_.shard_index(pos)];

    if (block_cache_.enabled)
    {
        std::lock_guard lock(shard.mtx);
        if (const auto it = shard.block_map.find(pos); it != shard.block_map.end())
        {
            hot_stats_[stripe_idx].cache_hits.fetch_add(1, std::memory_order_relaxed);
            shard.lru_queue.splice(shard.lru_queue.begin(), shard.lru_queue, it->second);
            std::shared_ptr<ShardedBlockCache::BlockElem> elem_ptr = *(it->second);
            return {elem_ptr, &(elem_ptr->data)};
        }
    }

    hot_stats_[stripe_idx].cache_misses.fetch_add(1, std::memory_order_relaxed);
    hot_stats_[stripe_idx].sst_disk_reads.fetch_add(1, std::memory_order_relaxed);

    const uint64_t block_size = next_offset - block_offset;
    std::vector<std::byte> block_data(block_size);

#ifdef _WIN32
    std::ifstream sst_file(meta.file_path, std::ios::binary);
    if (!sst_file.is_open()) return nullptr;
    sst_file.seekg(block_offset, std::ios::beg);
    if (!coding::read_buffer(sst_file, std::span{block_data}))
        throw std::runtime_error("Cannot read SST block");
#else
    auto fd_holder = fd_cache_.get_or_open(meta.sst_id, meta.file_path);
    if (!fd_holder) return nullptr;
    if (!pread_all_fd(fd_holder->fd, std::span{block_data}, block_offset))
        throw std::runtime_error("Cannot pread SST block");
#endif

    if (!block_cache_.enabled || block_data.size() > shard.max_bytes)
    {
        auto direct = std::make_shared<std::vector<std::byte>>(std::move(block_data));
        return direct;
    }

    std::shared_ptr<ShardedBlockCache::BlockElem> new_elem;
    {
        std::lock_guard lock(shard.mtx);
        if (const auto it = shard.block_map.find(pos); it != shard.block_map.end())
        {
            shard.lru_queue.splice(shard.lru_queue.begin(), shard.lru_queue, it->second);
            std::shared_ptr<ShardedBlockCache::BlockElem> elem_ptr = *(it->second);
            return {elem_ptr, &(elem_ptr->data)};
        }

        const size_t entry_bytes = block_data.size();
        while (shard.used_bytes + entry_bytes > shard.max_bytes && !shard.lru_queue.empty())
        {
            auto& tail = shard.lru_queue.back();
            shard.used_bytes -= tail->data.size();
            shard.block_map.erase(tail->pos);
            shard.lru_queue.pop_back();
        }

        new_elem = std::make_shared<ShardedBlockCache::BlockElem>(
            ShardedBlockCache::BlockElem{pos, std::move(block_data)});
        shard.lru_queue.push_front(new_elem);
        shard.block_map[pos] = shard.lru_queue.begin();
        shard.used_bytes += entry_bytes;
    }
    return {new_elem, &(new_elem->data)};
}

SearchResult mini_kv_store::search_in_sstable_meta(const std::string_view key, const TableMeta& meta, size_t stripe_idx) const
{
    const auto& sparse_index = meta.sparse_index;
    if (sparse_index.empty()) return {SearchStatus::kNotFound, ""};

    auto first_ge = std::lower_bound(sparse_index.begin(), sparse_index.end(), key,
        [](const IndexRecord& elem, const std::string_view k)
        {
            return elem.key < k;
        });

    if (first_ge == sparse_index.begin() && first_ge->key > key)
    {
        return {SearchStatus::kNotFound, ""};
    }

    std::array<std::pair<uint64_t, uint64_t>, 2> candidate_blocks{};
    size_t candidate_count = 0;

    auto add_block = [&](size_t index)
    {
        const uint64_t end = index + 1 < sparse_index.size() ? sparse_index[index + 1].offset : meta.data_end;
        candidate_blocks[candidate_count++] = {sparse_index[index].offset, end};
    };

    if (!meta.may_have_cross_block_duplicates)
    {
        size_t target_idx = 0;
        if (first_ge != sparse_index.end() && first_ge->key == key)
        {
            target_idx = static_cast<size_t>(first_ge - sparse_index.begin());
        }
        else if (first_ge == sparse_index.end())
        {
            target_idx = sparse_index.size() - 1;
        }
        else
        {
            target_idx = static_cast<size_t>(first_ge - sparse_index.begin() - 1);
        }
        add_block(target_idx);
    }
    else
    {
        size_t first_index = first_ge == sparse_index.begin() ? 0 :
                             static_cast<size_t>(first_ge - sparse_index.begin() - 1);
        if (first_ge == sparse_index.end()) first_index = sparse_index.size() - 1;
        const bool check_equal_block = first_ge != sparse_index.end() &&
                                       first_ge != sparse_index.begin() && first_ge->key == key;
        add_block(first_index);
        if (check_equal_block) add_block(first_index + 1);
    }

    for (size_t candidate = 0; candidate < candidate_count; ++candidate)
    {
        const auto [target_block_offset, next_block_offset] = candidate_blocks[candidate];
        auto block_data_ptr = fetch_block(meta, target_block_offset, next_block_offset, stripe_idx);
        if (!block_data_ptr) return {SearchStatus::FNotOpen, ""};

        const std::span<const std::byte> buffer{*block_data_ptr};
        size_t offset = 0;
        size_t records_end = buffer.size();

        if (meta.has_restarts && buffer.size() >= sizeof(uint32_t))
        {
            const uint32_t num_restarts = coding::decode_fixed<uint32_t>(buffer.last<sizeof(uint32_t)>());
            const size_t trailer_bytes = (static_cast<size_t>(num_restarts) + 1) * sizeof(uint32_t);
            if (trailer_bytes <= buffer.size() && num_restarts > 0)
            {
                records_end = buffer.size() - trailer_bytes;
                const auto restarts_span = buffer.subspan(records_end, num_restarts * sizeof(uint32_t));
                auto read_restart_off = [&](size_t idx) -> uint32_t
                {
                    return coding::decode_fixed<uint32_t>(
                        restarts_span.subspan(idx * sizeof(uint32_t)).first<sizeof(uint32_t)>());
                };
                auto read_key_at = [&](uint32_t pos) -> std::string_view
                {
                    const auto iks = coding::decode_fixed<uint32_t>(
                        buffer.subspan(pos).first<sizeof(uint32_t)>());
                    const uint32_t rks = iks - static_cast<uint32_t>(sizeof(uint64_t));
                    return {reinterpret_cast<const char*>(buffer.data() + pos + sizeof(uint32_t)), rks};
                };

                size_t lo = 0;
                size_t hi = num_restarts;
                while (lo < hi)
                {
                    const size_t mid = lo + (hi - lo) / 2;
                    if (read_key_at(read_restart_off(mid)) < key)
                    {
                        lo = mid + 1;
                    }
                    else
                    {
                        hi = mid;
                    }
                }
                if (lo < num_restarts && read_key_at(read_restart_off(lo)) == key)
                {
                    offset = read_restart_off(lo);
                }
                else if (lo == 0)
                {
                    continue; // Target key precedes first key in this block
                }
                else
                {
                    offset = read_restart_off(lo - 1);
                }
            }
        }

        while (offset < records_end)
        {
            const auto internal_key_size =
                coding::decode_fixed<uint32_t>(buffer.subspan(offset).first<sizeof(uint32_t)>());
            offset += sizeof(internal_key_size);

            const auto real_key_size = internal_key_size - static_cast<uint32_t>(sizeof(uint64_t));
            const std::string_view current_key(reinterpret_cast<const char*>(buffer.data() + offset), real_key_size);
            offset += real_key_size;

            const int cmp = current_key.compare(key);
            if (cmp == 0)
            {
                const auto pack = coding::decode_fixed<uint64_t>(buffer.subspan(offset).first<sizeof(uint64_t)>());
                const auto type = static_cast<OperationType>(pack & 0xFFU);
                offset += sizeof(pack);

                const auto value_size =
                    coding::decode_fixed<uint32_t>(buffer.subspan(offset).first<sizeof(uint32_t)>());
                offset += sizeof(value_size);

                if (type == OperationType::kDeletion)
                {
                    return {SearchStatus::kFoundDeletion, ""};
                }
                return {SearchStatus::kFoundValue,
                        std::string(reinterpret_cast<const char*>(buffer.data() + offset), value_size)};
            }
            if (cmp > 0) break;

            offset += sizeof(uint64_t);
            const auto value_size =
                coding::decode_fixed<uint32_t>(buffer.subspan(offset).first<sizeof(uint32_t)>());
            offset += sizeof(value_size) + value_size;
        }
    }

    return {SearchStatus::kNotFound, ""};
}
