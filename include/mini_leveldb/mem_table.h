#ifndef MINI_LEVELDB_ORDERED_MAP_H
#define MINI_LEVELDB_ORDERED_MAP_H

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <iterator>
#include <memory_resource>
#include <span>
#include <string_view>

#include "mini_leveldb/db_format.h"

// --- Lock-free-read, single-writer in-memory Skip List backed by PMR Arena ---
class mem_table
{
    struct Node;

public:
    explicit mem_table(size_t arena_hint_bytes = 64 * 1024);
    ~mem_table();

    // --- Disable copy & move semantics ---
    mem_table(const mem_table&) = delete;
    mem_table& operator=(const mem_table&) = delete;
    mem_table(mem_table&&) = delete;
    mem_table& operator=(mem_table&&) = delete;

    // --- Iterators (for immutable/flushing traversal) ---
    class skip_list_iterator
    {
        friend class mem_table;
        explicit skip_list_iterator(Node*);

    public:
        using iterator_category = std::forward_iterator_tag;
        using difference_type = std::ptrdiff_t;
        using value_type = ParsedRecordView;
        using reference = value_type;

        [[nodiscard]] reference operator*() const;
        [[nodiscard]] std::span<const std::byte> raw_payload() const;
        skip_list_iterator& operator++();
        skip_list_iterator operator++(int);
        bool operator==(const skip_list_iterator&) const;

    private:
        Node* current_;
    };
    using const_iterator = skip_list_iterator;
    [[nodiscard]] skip_list_iterator begin() const;
    [[nodiscard]] skip_list_iterator end() const;
    [[nodiscard]] const_iterator cbegin() const;

    // --- CRUD (get() is safe concurrently with a single external writer) ---
    [[nodiscard]] SearchResult get(std::string_view key) const;
    void insert_record(std::string_view key, uint64_t seq, std::string_view value);
    void insert_tombstone(std::string_view key, uint64_t seq);

    // --- Space consumption & WAL association ---
    [[nodiscard]] size_t approximate_memory_usage() const noexcept;
    [[nodiscard]] uint64_t wal_id() const noexcept { return wal_id_; }
    void set_wal_id(uint64_t id) noexcept { wal_id_ = id; }

private:
    static constexpr int kMaxLevel = 15; // 16 levels: 0..15

    struct Node
    {
        Node(int height, std::string_view key, uint64_t seq, OperationType type,
             std::string_view value, std::pmr::polymorphic_allocator<>& alloc);
        ~Node();

        std::byte* payload_data = nullptr;
        uint32_t payload_size = 0;
        uint32_t height = 0;
        std::atomic<Node*>* forward = nullptr;

        [[nodiscard]] std::string_view decode_key() const noexcept;
        [[nodiscard]] ParsedRecordView decode() const noexcept;
        [[nodiscard]] std::span<const std::byte> raw_payload() const noexcept
        {
            return {payload_data, payload_size};
        }
    };

    // --- Memory management (must be declared before head_ initialization) ---
    std::pmr::monotonic_buffer_resource arena_;
    std::pmr::polymorphic_allocator<> alloc_;
    std::atomic<size_t> usage_{0};
    uint64_t wal_id_ = 0;

    // --- Skip List structure ---
    Node* head_ = nullptr;
    std::atomic<int> current_level_{0};
    uint64_t rng_state_;

    int random_height() noexcept;
    void internal_put(std::string_view key, uint64_t seq, OperationType type, std::string_view value);
};

#endif // MINI_LEVELDB_ORDERED_MAP_H
