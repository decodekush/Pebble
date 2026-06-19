#include "mini_leveldb/compaction.h"
#include "mini_leveldb/coding.h"
#include "mini_leveldb/mini_kv_store.h"

#include <algorithm>
#include <limits>
#include <queue>
#include <stdexcept>

namespace
{
    bool ranges_overlap(std::string_view a_min, std::string_view a_max,
                        std::string_view b_min, std::string_view b_max) noexcept
    {
        return !(a_max < b_min || a_min > b_max);
    }

    bool has_overlap_in_deeper_levels(const Version& ver,
                                      size_t start_level,
                                      std::string_view range_min,
                                      std::string_view range_max) noexcept
    {
        for (size_t lvl = start_level; lvl < ver.levels.size(); ++lvl)
        {
            for (const auto& meta : ver.levels[lvl])
            {
                if (ranges_overlap(meta->min_key, meta->max_key, range_min, range_max))
                {
                    return true;
                }
            }
        }
        return false;
    }

    uint64_t sum_level_bytes(const std::vector<std::shared_ptr<const TableMeta>>& level) noexcept
    {
        uint64_t total = 0;
        for (const auto& m : level) total += m->file_size;
        return total;
    }
} // namespace

std::vector<std::shared_ptr<const TableMeta>> CompactionStrategy::execute_compaction_split(
    mini_kv_store* store,
    const std::vector<std::shared_ptr<const TableMeta>>& input_tables,
    bool drop_tombstones,
    size_t target_file_size)
{
    std::vector<std::shared_ptr<const TableMeta>> outputs;
    if (input_tables.empty()) return outputs;

    uint64_t input_bytes = 0;
    for (const auto& m : input_tables) input_bytes += m->file_size;
    store->stats_.compaction_bytes_read.fetch_add(input_bytes, std::memory_order_relaxed);

    struct HeapNode
    {
        ParsedRecord record;
        size_t scanner_idx;
        bool operator>(const HeapNode& other) const
        {
            const int cmp = record.key.compare(other.record.key);
            if (cmp == 0) return record.seq < other.record.seq;
            return cmp > 0;
        }
    };

    std::vector<mini_kv_store::sst_scanner> scanners;
    scanners.reserve(input_tables.size());
    std::priority_queue<HeapNode, std::vector<HeapNode>, std::greater<>> min_heap;

    for (size_t i = 0; i < input_tables.size(); ++i)
    {
        scanners.emplace_back(input_tables[i]->file_path.string());
        if (scanners.back().has_next())
        {
            min_heap.push({scanners.back().next(), i});
        }
    }

    // Active output SST state
    uint64_t cur_sst_id = 0;
    std::string cur_sst_path;
    std::ofstream cur_file;
    std::vector<IndexRecord> cur_index;
    std::vector<std::string> cur_bloom_keys;
    uint64_t cur_offset = 0;
    uint64_t last_block_offset = 0;
    uint64_t cur_max_seq = 0;
    std::string cur_min_key;
    std::string cur_max_key;
    bool cur_open = false;
    uint64_t total_bytes_written = 0;

    auto open_next_sst = [&]()
    {
        cur_sst_id = store->next_sst_id_.fetch_add(1, std::memory_order_relaxed);
        cur_sst_path = store->generate_sst_filename(cur_sst_id);
        cur_file.open(cur_sst_path, std::ios::binary | std::ios::trunc);
        if (!cur_file.is_open()) throw std::runtime_error("Cannot open compaction SST");
        cur_index.clear();
        cur_bloom_keys.clear();
        cur_offset = 0;
        last_block_offset = 0;
        cur_max_seq = 0;
        cur_min_key.clear();
        cur_max_key.clear();
        cur_open = true;
    };

    auto finalize_current_sst = [&]()
    {
        if (!cur_open) return;
        const uint64_t index_offset = cur_offset;
        std::vector<uint8_t> bloom_data = store->generate_bloom_filter(cur_bloom_keys);
        mini_kv_store::write_sst_trailer(
            cur_file, index_offset, cur_index, bloom_data, cur_min_key, cur_max_key, cur_max_seq);

        cur_file.flush();
        if (!cur_file) throw std::runtime_error("Cannot write compaction SST");
        const uint64_t file_size = static_cast<uint64_t>(cur_file.tellp());
        cur_file.close();
        if (!cur_file) throw std::runtime_error("Cannot close compaction SST");
        store->sync_file_if_required(cur_sst_path);

        auto meta = std::make_shared<TableMeta>();
        meta->sst_id = cur_sst_id;
        meta->file_size = file_size;
        meta->data_end = index_offset;
        meta->max_seq = cur_max_seq;
        meta->min_key = std::move(cur_min_key);
        meta->max_key = std::move(cur_max_key);
        meta->sparse_index = std::move(cur_index);
        meta->bloom_filter = std::move(bloom_data);
        meta->may_have_cross_block_duplicates = false;
        meta->file_path = cur_sst_path;

        outputs.push_back(std::move(meta));
        total_bytes_written += file_size;
        cur_open = false;
    };

    std::string last_key;
    bool have_last_key = false;
    const uint64_t block_size = std::max<size_t>(store->options_.block_size, 512);

    while (!min_heap.empty())
    {
        HeapNode top = std::move(const_cast<HeapNode&>(min_heap.top()));
        min_heap.pop();

        if (!have_last_key || top.record.key != last_key)
        {
            last_key = top.record.key;
            have_last_key = true;

            if (!drop_tombstones || top.record.type != OperationType::kDeletion)
            {
                if (cur_open && cur_offset >= target_file_size)
                {
                    finalize_current_sst();
                }
                if (!cur_open)
                {
                    open_next_sst();
                    cur_min_key = top.record.key;
                }

                if (cur_offset - last_block_offset >= block_size || cur_offset == 0)
                {
                    cur_index.emplace_back(IndexRecord{top.record.key, cur_offset});
                    last_block_offset = cur_offset;
                }

                cur_bloom_keys.push_back(top.record.key);
                cur_max_key = top.record.key;
                if (top.record.seq > cur_max_seq) cur_max_seq = top.record.seq;

                const uint32_t internal_key_size = static_cast<uint32_t>(top.record.key.size() + sizeof(uint64_t));
                coding::write_raw(cur_file, internal_key_size);
                coding::write_slice(cur_file, top.record.key);
                const uint64_t pack = (top.record.seq << 8) | static_cast<uint8_t>(top.record.type);
                coding::write_raw(cur_file, pack);
                const uint32_t value_size = static_cast<uint32_t>(top.record.value.size());
                coding::write_raw(cur_file, value_size);
                coding::write_slice(cur_file, top.record.value);

                cur_offset = static_cast<uint64_t>(cur_file.tellp());
            }
        }

        if (scanners[top.scanner_idx].has_next())
        {
            min_heap.push({scanners[top.scanner_idx].next(), top.scanner_idx});
        }
    }

    finalize_current_sst();

    if (total_bytes_written > 0)
    {
        store->stats_.compaction_bytes_written.fetch_add(total_bytes_written, std::memory_order_relaxed);
    }
    store->stats_.compactions_completed.fetch_add(1, std::memory_order_relaxed);

    return outputs;
}

void LeveledCompaction::compact(mini_kv_store* store)
{
    const size_t l0_trigger = std::max<size_t>(store->options_.l0_compaction_trigger, 2);
    const size_t l1_max_bytes = store->options_.effective_l1_max_bytes();
    const size_t multiplier = std::max<size_t>(store->options_.level_size_multiplier, 2);
    const size_t target_sst_bytes = store->options_.effective_target_sst_bytes();

    // Limit cascade steps per wake-up so background compaction makes bounded progress cleanly
    for (int round = 0; round < 32; ++round)
    {
        std::shared_ptr<const Version> ver = store->snapshot_version();
        const size_t num_levels = ver->levels.size();
        if (num_levels < 2) return;
        if (level_cursors_.size() < num_levels) level_cursors_.resize(num_levels, 0);

        // Priority 1: Compact L0 -> L1 when L0 reaches trigger
        if (ver->levels[0].size() >= l0_trigger)
        {
            const auto& l0_files = ver->levels[0];
            std::string range_min = l0_files.front()->min_key;
            std::string range_max = l0_files.front()->max_key;
            for (const auto& m : l0_files)
            {
                if (m->min_key < range_min) range_min = m->min_key;
                if (m->max_key > range_max) range_max = m->max_key;
            }

            std::vector<std::shared_ptr<const TableMeta>> input_tables = l0_files;
            std::vector<std::shared_ptr<const TableMeta>> surviving_l1;

            for (const auto& m : ver->levels[1])
            {
                if (ranges_overlap(m->min_key, m->max_key, range_min, range_max))
                {
                    if (m->min_key < range_min) range_min = m->min_key;
                    if (m->max_key > range_max) range_max = m->max_key;
                    input_tables.push_back(m);
                }
                else
                {
                    surviving_l1.push_back(m);
                }
            }

            const bool drop_tombstones = !has_overlap_in_deeper_levels(*ver, 2, range_min, range_max);
            auto new_l1 = execute_compaction_split(store, input_tables, drop_tombstones, target_sst_bytes);

            auto next_ver = std::make_shared<Version>(*ver);
            next_ver->levels[0].clear();
            next_ver->levels[1] = std::move(surviving_l1);
            next_ver->levels[1].insert(next_ver->levels[1].end(), new_l1.begin(), new_l1.end());
            std::sort(next_ver->levels[1].begin(), next_ver->levels[1].end(),
                      [](const auto& a, const auto& b) { return a->min_key < b->min_key; });

            std::unique_lock manifest_lock(store->manifest_mutex_);
            try
            {
                store->save_manifest_for_version(*next_ver);
            }
            catch (...)
            {
                for (const auto& created : new_l1) created->obsolete.store(true, std::memory_order_release);
                throw;
            }
            store->publish_version_locked(std::move(next_ver), input_tables);
            continue;
        }

        // Priority 2: Pick the level L_i (1 <= i <= num_levels - 2) with highest budget ratio > 1.0
        int pick_level = -1;
        double best_score = 1.0;
        uint64_t budget = l1_max_bytes;
        for (size_t lvl = 1; lvl + 1 < num_levels; ++lvl)
        {
            const uint64_t bytes = sum_level_bytes(ver->levels[lvl]);
            const double score = static_cast<double>(bytes) / static_cast<double>(budget);
            if (score > best_score && !ver->levels[lvl].empty())
            {
                best_score = score;
                pick_level = static_cast<int>(lvl);
            }
            budget *= multiplier;
        }

        if (pick_level < 0) break;

        const auto& src_level = ver->levels[pick_level];
        const auto& dst_level = ver->levels[pick_level + 1];

        // Choose SSTable from src_level minimizing overlap bytes in dst_level (tie-break round-robin)
        size_t start_idx = level_cursors_[pick_level] % src_level.size();
        size_t best_idx = start_idx;
        uint64_t min_overlap_bytes = std::numeric_limits<uint64_t>::max();
        for (size_t step = 0; step < src_level.size(); ++step)
        {
            const size_t idx = (start_idx + step) % src_level.size();
            const auto& cand = src_level[idx];
            uint64_t overlap_bytes = 0;
            for (const auto& d : dst_level)
            {
                if (ranges_overlap(cand->min_key, cand->max_key, d->min_key, d->max_key))
                {
                    overlap_bytes += d->file_size;
                }
            }
            if (overlap_bytes < min_overlap_bytes)
            {
                min_overlap_bytes = overlap_bytes;
                best_idx = idx;
                if (overlap_bytes == 0) break; // Trivial zero-overlap move candidate!
            }
        }
        level_cursors_[pick_level] = (best_idx + 1) % src_level.size();

        const auto victim = src_level[best_idx];
        std::vector<std::shared_ptr<const TableMeta>> input_tables{victim};
        std::vector<std::shared_ptr<const TableMeta>> surviving_dst;

        std::string range_min = victim->min_key;
        std::string range_max = victim->max_key;

        for (const auto& d : dst_level)
        {
            if (ranges_overlap(victim->min_key, victim->max_key, d->min_key, d->max_key))
            {
                if (d->min_key < range_min) range_min = d->min_key;
                if (d->max_key > range_max) range_max = d->max_key;
                input_tables.push_back(d);
            }
            else
            {
                surviving_dst.push_back(d);
            }
        }

        const bool drop_tombstones =
            !has_overlap_in_deeper_levels(*ver, static_cast<size_t>(pick_level + 2), range_min, range_max);

        std::vector<std::shared_ptr<const TableMeta>> new_dst_tables;
        if (input_tables.size() == 1 && !drop_tombstones)
        {
            // Zero-overlap trivial move from L_i to L_{i+1}: zero disk I/O!
            new_dst_tables.push_back(victim);
            input_tables.clear(); // Not retired/deleted; moved directly!
        }
        else
        {
            new_dst_tables = execute_compaction_split(store, input_tables, drop_tombstones, target_sst_bytes);
        }

        auto next_ver = std::make_shared<Version>(*ver);
        next_ver->levels[pick_level].erase(next_ver->levels[pick_level].begin() + static_cast<std::ptrdiff_t>(best_idx));
        next_ver->levels[pick_level + 1] = std::move(surviving_dst);
        next_ver->levels[pick_level + 1].insert(
            next_ver->levels[pick_level + 1].end(), new_dst_tables.begin(), new_dst_tables.end());
        std::sort(next_ver->levels[pick_level + 1].begin(), next_ver->levels[pick_level + 1].end(),
                  [](const auto& a, const auto& b) { return a->min_key < b->min_key; });

        std::unique_lock manifest_lock(store->manifest_mutex_);
        try
        {
            store->save_manifest_for_version(*next_ver);
        }
        catch (...)
        {
            if (!input_tables.empty())
            {
                for (const auto& created : new_dst_tables)
                {
                    created->obsolete.store(true, std::memory_order_release);
                }
            }
            throw;
        }
        store->publish_version_locked(std::move(next_ver), input_tables);
    }
}

void SizeTieredCompaction::compact(mini_kv_store* store)
{
    const size_t trigger = std::max<size_t>(store->options_.size_tiered_trigger, 2);

    while (true)
    {
        std::shared_ptr<const Version> ver = store->snapshot_version();
        const size_t num_levels = ver->levels.size();
        if (num_levels == 0) break;

        int compact_level = -1;
        for (size_t i = 0; i < num_levels; ++i)
        {
            if (ver->levels[i].size() >= trigger)
            {
                compact_level = static_cast<int>(i);
                break;
            }
        }
        if (compact_level < 0) break;

        const size_t src_lvl = static_cast<size_t>(compact_level);
        const size_t next_lvl = std::min(src_lvl + 1, num_levels - 1);
        const auto files_to_compact = ver->levels[src_lvl];

        // Safe to drop tombstones only if no older runs exist at or below next_lvl
        bool drop_tombstones = true;
        if (src_lvl < next_lvl)
        {
            for (size_t i = next_lvl; i < num_levels; ++i)
            {
                if (!ver->levels[i].empty())
                {
                    drop_tombstones = false;
                    break;
                }
            }
        }
        // When src_lvl == next_lvl (bottom-most level in-place merge), all files at bottom level
        // are included and no deeper levels exist, so drop_tombstones remains true.

        auto new_tables = execute_compaction_split(
            store, files_to_compact, drop_tombstones, std::numeric_limits<size_t>::max());

        auto next_ver = std::make_shared<Version>(*ver);
        next_ver->levels[src_lvl].clear();
        for (const auto& t : new_tables)
        {
            next_ver->levels[next_lvl].push_back(t);
        }

        std::unique_lock manifest_lock(store->manifest_mutex_);
        try
        {
            store->save_manifest_for_version(*next_ver);
        }
        catch (...)
        {
            for (const auto& created : new_tables) created->obsolete.store(true, std::memory_order_release);
            throw;
        }
        store->publish_version_locked(std::move(next_ver), files_to_compact);
    }
}
