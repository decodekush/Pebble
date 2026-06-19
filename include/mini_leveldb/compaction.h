#ifndef MINI_LEVELDB_COMPACTION_H
#define MINI_LEVELDB_COMPACTION_H

#include <cstddef>
#include <cstdint>
#include <memory>
#include <vector>

class mini_kv_store;
struct TableMeta;

class CompactionStrategy
{
public:
    virtual ~CompactionStrategy() = default;

    // Executes the compaction strategy on the store.
    virtual void compact(mini_kv_store* store) = 0;

protected:
    static std::vector<std::shared_ptr<const TableMeta>> execute_compaction_split(
        mini_kv_store* store,
        const std::vector<std::shared_ptr<const TableMeta>>& input_tables,
        bool drop_tombstones,
        size_t target_file_size);
};

class LeveledCompaction : public CompactionStrategy
{
public:
    void compact(mini_kv_store* store) override;

private:
    std::vector<size_t> level_cursors_;
};

class SizeTieredCompaction : public CompactionStrategy
{
public:
    void compact(mini_kv_store* store) override;
};

#endif // MINI_LEVELDB_COMPACTION_H
