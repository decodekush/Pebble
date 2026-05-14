#include <algorithm>
#include <array>
#include <cerrno>
#include <charconv>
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

mini_kv_store::mini_kv_store(CompactionType compaction_type)
    : mini_kv_store(Options{.compaction_type = compaction_type})
{
}

mini_kv_store::mini_kv_store(Options options)
    : options_(std::move(options)),
      db_dir_(options_.db_dir.empty() ? std::filesystem::path(".") : options_.db_dir),
      memtable_size_threshold_(options_.memtable_size_threshold),
      compaction_type_(options_.compaction_type),
      levels_(std::max<size_t>(options_.num_levels, 2))
{
    std::filesystem::create_directories(db_dir_);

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

    active_wal_id_ = next_wal_id_++;
    data_->set_wal_id(active_wal_id_);
    open_wal_segment(active_wal_id_);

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
    if (closed_) return;

    uint64_t empty_trailing_wal_id = 0;
    if (data_ && data_->approximate_memory_usage() != 0)
    {
        std::lock_guard lock(bg_mutex_);
        bg_queue_.push_back(data_);
        ++submitted_flush_seq_;
        data_.reset();
    }
    else
    {
        empty_trailing_wal_id = active_wal_id_;
    }

    closed_ = true;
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
    if (closed_) throw std::runtime_error("Store is closed");

    uint64_t target_seq = 0;
    {
        std::unique_lock lock(rw_mutex);
        {
            std::lock_guard bg_lock(bg_mutex_);
            if (bg_error_) std::rethrow_exception(bg_error_);
        }
        if (data_ && data_->approximate_memory_usage() > 0)
        {
            auto replacement = std::make_shared<mem_table>();
            const uint64_t new_wal_id = next_wal_id_++;
            {
                std::lock_guard wal_lock(wal_mutex_);
                close_wal_segment();
                open_wal_segment(new_wal_id);
            }
            active_wal_id_ = new_wal_id;
            replacement->set_wal_id(new_wal_id);
            {
                std::lock_guard bg_lock(bg_mutex_);
                bg_queue_.push_back(std::move(data_));
                target_seq = ++submitted_flush_seq_;
                data_ = std::move(replacement);
            }
            bg_cv_.notify_one();
        }
        else
        {
            std::lock_guard bg_lock(bg_mutex_);
            target_seq = submitted_flush_seq_;
        }
    }

    std::unique_lock bg_lock(bg_mutex_);
    flush_done_cv_.wait(bg_lock, [this, target_seq]
    {
        return completed_flush_seq_ >= target_seq || bg_error_ != nullptr || stop_bg_thread_.load();
    });
    if (bg_error_) std::rethrow_exception(bg_error_);
}

std::string mini_kv_store::get(const std::string_view key) const
{
    std::shared_lock lifecycle_lock(lifecycle_mutex_);
    if (closed_) throw std::runtime_error("Store is closed");
    stats_.gets.fetch_add(1, std::memory_order_relaxed);

    {
        std::shared_lock lock(rw_mutex);
        auto [status, value] = data_->get(key);
        if (status == SearchStatus::kFoundValue) return value;
        if (status == SearchStatus::kFoundDeletion) return "";
    }

    {
        std::shared_lock lock(bg_mutex_);
        for (const auto& it : std::ranges::reverse_view(bg_queue_))
        {
            auto [status, value] = it->get(key);
            if (status == SearchStatus::kFoundValue) return value;
            if (status == SearchStatus::kFoundDeletion) return "";
        }
    }

    std::shared_lock manifest_lock(manifest_mutex_);
    const auto& current_matrix = levels_;

    for (const auto id : std::ranges::reverse_view(current_matrix[0]))
    {
        if (!may_exist_in_sst(id, key)) continue;
        auto disk_result = search_in_sstable(key, id);
        if (disk_result.status == SearchStatus::FNotOpen) throw std::runtime_error("Cannot read referenced SST");
        if (disk_result.status == SearchStatus::kFoundValue) return disk_result.value;
        if (disk_result.status == SearchStatus::kFoundDeletion) return "";
    }

    for (size_t lvl = 1; lvl < current_matrix.size(); ++lvl)
    {
        const auto& current_level_files = current_matrix[lvl];
        if (current_level_files.empty()) continue;

        if (compaction_type_ == CompactionType::kSizeTiered)
        {
            for (const auto id : std::ranges::reverse_view(current_level_files))
            {
                if (!may_exist_in_sst(id, key)) continue;
                auto disk_result = search_in_sstable(key, id);
                if (disk_result.status == SearchStatus::FNotOpen) throw std::runtime_error("Cannot read referenced SST");
                if (disk_result.status == SearchStatus::kFoundValue) return disk_result.value;
                if (disk_result.status == SearchStatus::kFoundDeletion) return "";
            }
        }
        else
        {
            uint64_t target_sst_id = 0;
            bool found_file = false;

            {
                std::shared_lock cache_lock(cache_mutex_);
                auto it = std::upper_bound(current_level_files.begin(), current_level_files.end(), key,
                    [this](const std::string_view k, const uint64_t id)
                    {
                        if (index_cache_.at(id).empty()) return false;
                        return k < index_cache_.at(id).front().key;
                    });
                if (it != current_level_files.begin())
                {
                    target_sst_id = *(it - 1);
                    found_file = true;
                }
            }

            if (found_file)
            {
                if (!may_exist_in_sst(target_sst_id, key)) continue;

                auto disk_result = search_in_sstable(key, target_sst_id);
                if (disk_result.status == SearchStatus::FNotOpen) throw std::runtime_error("Cannot read referenced SST");
                if (disk_result.status == SearchStatus::kFoundValue) return disk_result.value;
                if (disk_result.status == SearchStatus::kFoundDeletion) return "";
            }
        }
    }

    return "";
}

void mini_kv_store::put(const std::string_view key, const std::string_view value)
{
    std::shared_lock lifecycle_lock(lifecycle_mutex_);
    if (closed_) throw std::runtime_error("Store is closed");

    std::unique_lock lock(rw_mutex);
    {
        std::shared_lock bg_lock(bg_mutex_);
        if (bg_error_) std::rethrow_exception(bg_error_);
    }

    if (data_->approximate_memory_usage() >= memtable_size_threshold_)
    {
        auto replacement = std::make_shared<mem_table>();
        const uint64_t new_wal_id = next_wal_id_++;
        {
            std::lock_guard wal_lock(wal_mutex_);
            close_wal_segment();
            open_wal_segment(new_wal_id);
        }
        active_wal_id_ = new_wal_id;
        replacement->set_wal_id(new_wal_id);
        {
            std::lock_guard bg_lock(bg_mutex_);
            bg_queue_.push_back(std::move(data_));
            ++submitted_flush_seq_;
            data_ = std::move(replacement);
        }
        bg_cv_.notify_one();
    }

    const uint64_t seq = current_seq_.fetch_add(1, std::memory_order_relaxed) & 0x00FFFFFFFFFFFFFFULL;
    append_to_wal(OperationType::kValue, seq, key, value);
    data_->insert_record(key, seq, value);

    stats_.puts.fetch_add(1, std::memory_order_relaxed);
    stats_.logical_bytes_written.fetch_add(key.size() + value.size(), std::memory_order_relaxed);
}

void mini_kv_store::erase(const std::string_view key)
{
    std::shared_lock lifecycle_lock(lifecycle_mutex_);
    if (closed_) throw std::runtime_error("Store is closed");

    std::unique_lock lock(rw_mutex);
    {
        std::shared_lock bg_lock(bg_mutex_);
        if (bg_error_) std::rethrow_exception(bg_error_);
    }

    if (data_->approximate_memory_usage() >= memtable_size_threshold_)
    {
        auto replacement = std::make_shared<mem_table>();
        const uint64_t new_wal_id = next_wal_id_++;
        {
            std::lock_guard wal_lock(wal_mutex_);
            close_wal_segment();
            open_wal_segment(new_wal_id);
        }
        active_wal_id_ = new_wal_id;
        replacement->set_wal_id(new_wal_id);
        {
            std::lock_guard bg_lock(bg_mutex_);
            bg_queue_.push_back(std::move(data_));
            ++submitted_flush_seq_;
            data_ = std::move(replacement);
        }
        bg_cv_.notify_one();
    }

    const uint64_t seq = current_seq_.fetch_add(1, std::memory_order_relaxed) & 0x00FFFFFFFFFFFFFFULL;
    append_to_wal(OperationType::kDeletion, seq, key, "");
    data_->insert_tombstone(key, seq);

    stats_.erases.fetch_add(1, std::memory_order_relaxed);
    stats_.logical_bytes_written.fetch_add(key.size(), std::memory_order_relaxed);
}

EngineStats mini_kv_store::get_stats() const
{
    EngineStats s;
    s.puts = stats_.puts.load(std::memory_order_relaxed);
    s.erases = stats_.erases.load(std::memory_order_relaxed);
    s.gets = stats_.gets.load(std::memory_order_relaxed);
    s.logical_bytes_written = stats_.logical_bytes_written.load(std::memory_order_relaxed);
    s.wal_bytes_written = stats_.wal_bytes_written.load(std::memory_order_relaxed);
    s.flush_bytes_written = stats_.flush_bytes_written.load(std::memory_order_relaxed);
    s.compaction_bytes_read = stats_.compaction_bytes_read.load(std::memory_order_relaxed);
    s.compaction_bytes_written = stats_.compaction_bytes_written.load(std::memory_order_relaxed);
    s.flushes_completed = stats_.flushes_completed.load(std::memory_order_relaxed);
    s.compactions_completed = stats_.compactions_completed.load(std::memory_order_relaxed);
    s.write_stalls = stats_.write_stalls.load(std::memory_order_relaxed);
    s.cache_hits = stats_.cache_hits.load(std::memory_order_relaxed);
    s.cache_misses = stats_.cache_misses.load(std::memory_order_relaxed);
    s.bloom_checks = stats_.bloom_checks.load(std::memory_order_relaxed);
    s.bloom_rejections = stats_.bloom_rejections.load(std::memory_order_relaxed);
    s.range_pruned = stats_.range_pruned.load(std::memory_order_relaxed);
    s.sst_disk_reads = stats_.sst_disk_reads.load(std::memory_order_relaxed);

    std::shared_lock manifest_lock(manifest_mutex_);
    s.level_file_counts.resize(levels_.size(), 0);
    s.level_byte_sizes.resize(levels_.size(), 0);
    for (size_t i = 0; i < levels_.size(); ++i)
    {
        s.level_file_counts[i] = levels_[i].size();
        for (uint64_t id : levels_[i])
        {
            std::error_code ec;
            const auto sz = std::filesystem::file_size(generate_sst_filename(id), ec);
            if (!ec)
            {
                s.level_byte_sizes[i] += sz;
                s.live_sst_bytes += sz;
            }
        }
    }
    return s;
}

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

    stats_.wal_bytes_written.fetch_add(total_size, std::memory_order_relaxed);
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
        if (wal_id >= next_wal_id_) next_wal_id_ = wal_id + 1;
        if (wal_id <= max_flushed_wal_id_)
        {
            std::filesystem::remove(path, ec);
            continue;
        }
        replay_segmented_wal(path, wal_id);
    }

    if (std::filesystem::exists(legacy_wal) && std::filesystem::file_size(legacy_wal, ec) > 0)
    {
        pending_legacy_wal_cleanup_id_ = next_wal_id_;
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

        // Verify CRC32 over [type_raw, seq, key_size, key, value_size, value]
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

void mini_kv_store::background_compaction_routine()
{
    while (true)
    {
        std::shared_ptr<mem_table> imm_to_flush;
        {
            std::unique_lock lock(bg_mutex_);
            bg_cv_.wait(lock, [this]
            {
                return stop_bg_thread_ || !bg_queue_.empty();
            });

            if (stop_bg_thread_ && bg_queue_.empty())
                return;

            imm_to_flush = bg_queue_.front();
        }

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
        flush_done_cv_.notify_all();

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
    }
}

void mini_kv_store::flush_imm_to_sstable(const std::shared_ptr<mem_table>& imm_to_flush)
{
    uint64_t sst_id = next_sst_id_.fetch_add(1, std::memory_order_relaxed);
    std::string sst_path = generate_sst_filename(sst_id);

    std::ofstream sst_file(sst_path, std::ios::binary | std::ios::trunc);
    if (!sst_file.is_open()) throw std::runtime_error("Cannot open SST for flush");

    std::vector<index_record> sparse_index;

    uint64_t current_offset = 0;
    uint64_t last_block_offset = 0;
    std::string previous_key;
    bool have_previous_key = false;

    std::vector<std::string> all_keys_for_bloom;

    for (auto it = imm_to_flush->begin(); it != imm_to_flush->end(); ++it)
    {
        auto view = *it;
        all_keys_for_bloom.emplace_back(view.key);

        auto raw_payload = it.raw_payload();

        if (constexpr uint64_t PAGE_SIZE = 4096;
            (current_offset - last_block_offset >= PAGE_SIZE || current_offset == 0) &&
            (!have_previous_key || view.key != previous_key))
        {
            sparse_index.emplace_back(std::string(view.key), current_offset);
            last_block_offset = current_offset;
        }

        coding::write_buffer(sst_file, raw_payload);
        current_offset += raw_payload.size();
        previous_key = view.key;
        have_previous_key = true;
    }

    uint64_t index_block_offset = current_offset;
    for (const auto& [idx_key, idx_offset] : sparse_index)
    {
        uint32_t k_size = static_cast<uint32_t>(idx_key.size());
        coding::write_raw(sst_file, k_size);
        coding::write_slice(sst_file, idx_key);
        coding::write_raw(sst_file, idx_offset);
    }

    uint64_t bloom_block_offset = sst_file.tellp();
    std::vector<uint8_t> bloom_data = generate_bloom_filter(all_keys_for_bloom);
    coding::write_buffer(sst_file, std::span<const uint8_t>{bloom_data});

    coding::write_raw(sst_file, index_block_offset);
    coding::write_raw(sst_file, bloom_block_offset);

    sst_file.flush();
    if (!sst_file) throw std::runtime_error("Cannot write SST during flush");
    const uint64_t total_sst_bytes = static_cast<uint64_t>(sst_file.tellp());
    sst_file.close();
    if (!sst_file) throw std::runtime_error("Cannot close SST after flush");

#ifndef _WIN32
    if (options_.wal_sync == SyncMode::kFsync)
    {
        fsync_file_path(sst_path);
    }
#endif

    {
        std::unique_lock cache_lock(cache_mutex_);
        bloom_cache_[sst_id] = std::move(bloom_data);
        index_cache_[sst_id] = std::move(sparse_index);
    }

    uint64_t flushed_wal_id = 0;
    {
        std::unique_lock manifest_lock(manifest_mutex_);
        levels_[0].push_back(sst_id);
        const uint64_t prev_flushed_wal = max_flushed_wal_id_;
        if (imm_to_flush->wal_id() > max_flushed_wal_id_)
        {
            max_flushed_wal_id_ = imm_to_flush->wal_id();
        }
        try
        {
            save_manifest();
            flushed_wal_id = max_flushed_wal_id_;
        }
        catch (...)
        {
            levels_[0].pop_back();
            max_flushed_wal_id_ = prev_flushed_wal;
            throw;
        }
    }

    if (flushed_wal_id != 0)
    {
        cleanup_flushed_wals(flushed_wal_id);
    }
    stats_.flush_bytes_written.fetch_add(total_sst_bytes, std::memory_order_relaxed);
    stats_.flushes_completed.fetch_add(1, std::memory_order_relaxed);
}

mini_kv_store::sst_scanner::sst_scanner(const std::string& path)
{
    file_.open(path, std::ios::binary);
    if (file_.is_open())
    {
        file_.seekg(-static_cast<std::streamoff>(sizeof(uint64_t) * 2), std::ios::end);
        coding::read_raw(file_, index_offset_);
        file_.seekg(0, std::ios::beg);
    }
    else
    {
        index_offset_ = 0;
    }
}

bool mini_kv_store::sst_scanner::has_next()
{
    if (!file_.is_open()) return false;
    const auto position = file_.tellg();
    return position != std::streampos(-1) &&
           static_cast<uint64_t>(static_cast<std::streamoff>(position)) < index_offset_;
}

ParsedRecord mini_kv_store::sst_scanner::next()
{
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

    return record;
}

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

void mini_kv_store::save_manifest() const
{
    const auto tmp_manifest = manifest_tmp_path();
    const auto real_manifest = manifest_path();

    std::ofstream out(tmp_manifest, std::ios::binary | std::ios::trunc);
    if (!out.is_open()) throw std::runtime_error("Cannot open MANIFEST.tmp");

    const uint64_t current_id = next_sst_id_.load(std::memory_order_relaxed);
    coding::write_raw(out, current_id);

    const uint32_t num_levels = static_cast<uint32_t>(levels_.size());
    coding::write_raw(out, num_levels);

    for (const auto& level : levels_)
    {
        uint32_t num_files = static_cast<uint32_t>(level.size());
        coding::write_raw(out, num_files);
        for (uint64_t sst_id : level)
        {
            coding::write_raw(out, sst_id);
        }
    }

    // Trailing v2 metadata (backward-compatible with prefix parsers)
    coding::write_raw(out, kManifestV2Magic);
    const uint64_t seq = current_seq_.load(std::memory_order_relaxed);
    coding::write_raw(out, seq);
    coding::write_raw(out, max_flushed_wal_id_);
    coding::write_raw(out, next_wal_id_);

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

    levels_.resize(num_levels);
    for (uint32_t i{0}; i < num_levels; ++i)
    {
        uint32_t num_files = 0;
        coding::read_raw(in, num_files);
        levels_[i].resize(num_files);
        for (uint32_t j{0}; j < num_files; ++j)
        {
            coding::read_raw(in, levels_[i][j]);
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
            next_wal_id_ = std::max(next_wal_id_, saved_next_wal);
            has_v2_meta = true;
        }
    }
    in.close();

    for (const auto& level : levels_)
    {
        for (uint64_t sst_id : level)
        {
            std::string sst_path = generate_sst_filename(sst_id);
            std::ifstream sst_file(sst_path, std::ios::binary | std::ios::ate);
            if (!sst_file.is_open()) throw std::runtime_error("MANIFEST references missing SST");

            uint64_t file_size = sst_file.tellg();
            if (file_size < 16) throw std::runtime_error("MANIFEST references truncated SST");

            sst_file.seekg(-16, std::ios::end);
            uint64_t index_offset = 0, bloom_offset = 0;
            coding::read_raw(sst_file, index_offset);
            coding::read_raw(sst_file, bloom_offset);
            if (!sst_file || index_offset > bloom_offset || bloom_offset > file_size - 16)
                throw std::runtime_error("Invalid SST footer");

            uint64_t bloom_size = (file_size - 16) - bloom_offset;
            std::vector<uint8_t> bloom_data(bloom_size);

            sst_file.seekg(bloom_offset, std::ios::beg);
            coding::read_buffer(sst_file, std::span{bloom_data});

            bloom_cache_[sst_id] = std::move(bloom_data);

            sst_file.seekg(index_offset, std::ios::beg);
            std::vector<index_record> sparse_index;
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
            index_cache_[sst_id] = std::move(sparse_index);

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
    }
}

uint32_t mini_kv_store::bloom_hash(std::string_view key, uint32_t seed)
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
    size_t num_bits = std::max(keys.size() * options_.bloom_bits_per_key, static_cast<size_t>(64));
    size_t num_bytes = (num_bits + 7) / 8;
    std::vector<uint8_t> filter(num_bytes, 0);

    for (const auto& key : keys)
    {
        for (const uint32_t seed : {0x12345678U, 0x87654321U, 0xABCDEF01U})
        {
            const uint32_t h = bloom_hash(key, seed) % (num_bytes * 8);
            filter[h / 8] |= (1 << (h % 8));
        }
    }
    return filter;
}

bool mini_kv_store::may_exist_in_sst(uint64_t sst_id, std::string_view key) const
{
    stats_.bloom_checks.fetch_add(1, std::memory_order_relaxed);
    std::shared_lock lock(cache_mutex_);
    auto it = bloom_cache_.find(sst_id);
    if (it == bloom_cache_.end() || it->second.empty())
    {
        return true;
    }

    const auto& filter = it->second;
    size_t num_bits = filter.size() * 8;

    constexpr std::array<uint32_t, 3> seeds{0x12345678U, 0x87654321U, 0xABCDEF01U};
    const bool may_exist = std::ranges::none_of(seeds, [&](const uint32_t seed)
    {
        const uint32_t h = bloom_hash(key, seed) % num_bits;
        return (filter[h / 8] & (1 << (h % 8))) == 0;
    });
    if (!may_exist)
    {
        stats_.bloom_rejections.fetch_add(1, std::memory_order_relaxed);
    }
    return may_exist;
}

std::shared_ptr<const std::vector<std::byte>> mini_kv_store::fetch_block(const uint64_t sst_id,
                                                                         const uint64_t block_offset,
                                                                         const uint64_t next_offset) const
{
    const BlockPos pos{sst_id, block_offset};

    {
        std::lock_guard lock(search_cache_.mtx_);
        if (const auto it = search_cache_.block_map_.find(pos); it != search_cache_.block_map_.end())
        {
            stats_.cache_hits.fetch_add(1, std::memory_order_relaxed);
            search_cache_.lru_queue_.splice(search_cache_.lru_queue_.begin(), search_cache_.lru_queue_, it->second);
            std::shared_ptr<lru_cache::block_elem> elem_ptr = *(it->second);
            return {elem_ptr, &(elem_ptr->data)};
        }
    }

    stats_.cache_misses.fetch_add(1, std::memory_order_relaxed);
    stats_.sst_disk_reads.fetch_add(1, std::memory_order_relaxed);

    const auto sst_path = generate_sst_filename(sst_id);
    std::ifstream sst_file(sst_path, std::ios::binary);
    if (!sst_file.is_open()) return nullptr;
    const uint64_t block_size = next_offset - block_offset;
    std::vector<std::byte> block_data(block_size);
    sst_file.seekg(block_offset, std::ios::beg);
    if (!coding::read_buffer(sst_file, std::span{block_data}))
        throw std::runtime_error("Cannot read SST block");
    sst_file.close();

    std::shared_ptr<lru_cache::block_elem> new_elem;
    {
        std::lock_guard lock(search_cache_.mtx_);
        if (const auto it = search_cache_.block_map_.find(pos); it != search_cache_.block_map_.end())
        {
            search_cache_.lru_queue_.splice(search_cache_.lru_queue_.begin(), search_cache_.lru_queue_, it->second);
            std::shared_ptr<lru_cache::block_elem> elem_ptr = *(it->second);
            return {elem_ptr, &(elem_ptr->data)};
        }

        if (search_cache_.block_map_.size() >= search_cache_.capacity_)
        {
            auto last = search_cache_.lru_queue_.end();
            --last;
            search_cache_.block_map_.erase(last->get()->pos);
            search_cache_.lru_queue_.pop_back();
        }

        new_elem = std::make_shared<lru_cache::block_elem>(lru_cache::block_elem{pos, std::move(block_data)});
        search_cache_.lru_queue_.push_front(new_elem);
        search_cache_.block_map_[pos] = search_cache_.lru_queue_.begin();
    }
    return {new_elem, &(new_elem->data)};
}

SearchResult mini_kv_store::search_in_sstable(const std::string_view key, const uint64_t sst_id) const
{
    const auto sst_path = generate_sst_filename(sst_id);
    std::ifstream sst_file(sst_path, std::ios::binary);
    if (!sst_file.is_open()) return {SearchStatus::FNotOpen, ""};

    std::array<std::pair<uint64_t, uint64_t>, 2> candidate_blocks{};
    size_t candidate_count = 0;
    {
        std::shared_lock lock(cache_mutex_);
        const auto& sparse_index = index_cache_.at(sst_id);
        if (sparse_index.empty()) return {SearchStatus::kNotFound, ""};
        auto first_ge = std::lower_bound(sparse_index.begin(), sparse_index.end(), key,
            [](const index_record& elem, const std::string_view k)
            {
                return elem.key < k;
            });
        if (first_ge == sparse_index.begin() && first_ge->key > key)
            return {SearchStatus::kNotFound, ""};
        size_t first_index = first_ge == sparse_index.begin() ? 0 :
                             static_cast<size_t>(first_ge - sparse_index.begin() - 1);
        if (first_ge == sparse_index.end()) first_index = sparse_index.size() - 1;
        const bool check_equal_block = first_ge != sparse_index.end() &&
                                       first_ge != sparse_index.begin() && first_ge->key == key;
        sst_file.seekg(-static_cast<std::streamoff>(sizeof(uint64_t) * 2), std::ios::end);
        uint64_t data_end = 0;
        if (!coding::read_raw(sst_file, data_end)) throw std::runtime_error("Invalid SST footer");
        auto add_block = [&](size_t index)
        {
            const uint64_t end = index + 1 < sparse_index.size() ? sparse_index[index + 1].offset : data_end;
            candidate_blocks[candidate_count++] = {sparse_index[index].offset, end};
        };
        add_block(first_index);
        if (check_equal_block) add_block(first_index + 1);
    }

    for (size_t candidate = 0; candidate < candidate_count; ++candidate)
    {
        const auto [target_block_offset, next_block_offset] = candidate_blocks[candidate];
        auto block_data_ptr = fetch_block(sst_id, target_block_offset, next_block_offset);
        if (!block_data_ptr) return {SearchStatus::FNotOpen, ""};

        size_t offset = 0;
        std::span buffer{*block_data_ptr};
        while (offset < buffer.size())
        {
            const auto internal_key_size = coding::decode_fixed<uint32_t>(buffer.subspan(offset).first<sizeof(uint32_t)>());
            offset += sizeof(internal_key_size);

            const auto real_key_size = internal_key_size - sizeof(uint64_t);
            const auto key_span = buffer.subspan(offset, real_key_size);
            const std::string_view current_key(reinterpret_cast<const char*>(key_span.data()), real_key_size);
            offset += real_key_size;

            const auto pack = coding::decode_fixed<uint64_t>(buffer.subspan(offset).first<sizeof(uint64_t)>());
            const auto type = static_cast<OperationType>(pack & 0xFF);
            offset += sizeof(pack);

            const auto value_size = coding::decode_fixed<uint32_t>(buffer.subspan(offset).first<sizeof(uint32_t)>());
            offset += sizeof(value_size);

            const auto value_span = buffer.subspan(offset, value_size);
            const std::string_view value(reinterpret_cast<const char*>(value_span.data()), value_size);
            offset += value_size;

            if (current_key == key)
            {
                if (type == OperationType::kDeletion)
                {
                    return {SearchStatus::kFoundDeletion, ""};
                }
                return {SearchStatus::kFoundValue, std::string(value)};
            }

            if (current_key.compare(key) > 0) break;
        }
    }

    return {SearchStatus::kNotFound, ""};
}
