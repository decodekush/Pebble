#include "mini_leveldb/mem_table.h"
#include "mini_leveldb/coding.h"

#include <array>
#include <cstring>
#include <memory>

namespace
{
    std::atomic<uint64_t> g_memtable_seed_seq{0x9E3779B97F4A7C15ULL};

    uint64_t splitmix64(uint64_t x) noexcept
    {
        x += 0x9E3779B97F4A7C15ULL;
        x = (x ^ (x >> 30U)) * 0xBF58476D1CE4E5B9ULL;
        x = (x ^ (x >> 27U)) * 0x94D049BB133111EBULL;
        return x ^ (x >> 31U);
    }
} // namespace

mem_table::mem_table(size_t arena_hint_bytes)
    : arena_(std::max<size_t>(arena_hint_bytes, 4096)),
      alloc_(&arena_),
      rng_state_(splitmix64(g_memtable_seed_seq.fetch_add(1, std::memory_order_relaxed)))
{
    if (rng_state_ == 0) rng_state_ = 0xDEADBEEF12345678ULL;
    auto* raw_mem = alloc_.allocate_bytes(sizeof(Node), alignof(Node));
    head_ = new (raw_mem) Node(kMaxLevel + 1, "", 0, OperationType::kValue, "", alloc_);
}

mem_table::~mem_table()
{
    Node* current = head_;
    while (current != nullptr)
    {
        Node* next = current->forward[0].load(std::memory_order_relaxed);
        std::destroy_at(current);
        current = next;
    }
}

mem_table::skip_list_iterator::skip_list_iterator(Node* current) : current_(current) {}

mem_table::skip_list_iterator::reference mem_table::skip_list_iterator::operator*() const
{
    return current_->decode();
}

std::span<const std::byte> mem_table::skip_list_iterator::raw_payload() const
{
    return current_->raw_payload();
}

mem_table::skip_list_iterator& mem_table::skip_list_iterator::operator++()
{
    current_ = current_->forward[0].load(std::memory_order_acquire);
    return *this;
}

mem_table::skip_list_iterator mem_table::skip_list_iterator::operator++(int)
{
    const auto tmp = *this;
    ++(*this);
    return tmp;
}

bool mem_table::skip_list_iterator::operator==(const skip_list_iterator&) const = default;

mem_table::skip_list_iterator mem_table::begin() const
{
    return skip_list_iterator{head_->forward[0].load(std::memory_order_acquire)};
}

mem_table::skip_list_iterator mem_table::end() const
{
    return skip_list_iterator{nullptr};
}

mem_table::const_iterator mem_table::cbegin() const
{
    return begin();
}

SearchResult mem_table::get(const std::string_view key) const
{
    Node* current = head_;
    const int top_level = current_level_.load(std::memory_order_acquire);
    for (int i = top_level; i >= 1; --i)
    {
        while (true)
        {
            Node* next = current->forward[i].load(std::memory_order_acquire);
            if (next == nullptr) break;
            if (next->decode_key() < key)
            {
                current = next;
            }
            else
            {
                break;
            }
        }
    }

    // At level 0, inspect the exact loaded `next` directly instead of re-loading
    // `current->forward[0]`, preventing a concurrent insertion between `current`
    // and `next` from masquerading as a missing key.
    while (true)
    {
        Node* next = current->forward[0].load(std::memory_order_acquire);
        if (next == nullptr) break;
        const std::string_view next_key = next->decode_key();
        const int cmp = next_key.compare(key);
        if (cmp < 0)
        {
            current = next;
        }
        else if (cmp == 0)
        {
            const auto view = next->decode();
            if (view.type == OperationType::kDeletion)
            {
                return {SearchStatus::kFoundDeletion, ""};
            }
            return {SearchStatus::kFoundValue, std::string(view.value)};
        }
        else
        {
            break;
        }
    }

    return {SearchStatus::kNotFound, ""};
}

void mem_table::insert_record(std::string_view key, uint64_t seq, std::string_view value)
{
    internal_put(key, seq, OperationType::kValue, value);
}

void mem_table::insert_tombstone(const std::string_view key, const uint64_t seq)
{
    internal_put(key, seq, OperationType::kDeletion, "");
}

size_t mem_table::approximate_memory_usage() const noexcept
{
    return usage_.load(std::memory_order_relaxed);
}

mem_table::Node::Node(const int h, const std::string_view key, const uint64_t seq, OperationType type,
                        const std::string_view value, std::pmr::polymorphic_allocator<>& alloc)
    : height(static_cast<uint32_t>(h))
{
    auto* fwd_mem = alloc.allocate_bytes(sizeof(std::atomic<Node*>) * height, alignof(std::atomic<Node*>));
    forward = static_cast<std::atomic<Node*>*>(fwd_mem);
    for (uint32_t i = 0; i < height; ++i)
    {
        std::construct_at(&forward[i], nullptr);
    }

    const uint32_t key_size = static_cast<uint32_t>(key.size());
    const uint32_t internal_key_size = key_size + static_cast<uint32_t>(sizeof(uint64_t));
    const uint32_t value_size = static_cast<uint32_t>(value.size());
    payload_size = static_cast<uint32_t>(sizeof(uint32_t) + internal_key_size + sizeof(uint32_t) + value_size);

    payload_data = static_cast<std::byte*>(alloc.allocate_bytes(payload_size, alignof(uint32_t)));
    std::byte* dst = payload_data;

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
}

mem_table::Node::~Node()
{
    if (forward != nullptr)
    {
        std::destroy_n(forward, height);
    }
}

std::string_view mem_table::Node::decode_key() const noexcept
{
    const std::span<const std::byte> buffer{payload_data, payload_size};
    const auto internal_key_size = coding::decode_fixed<uint32_t>(buffer.first<sizeof(uint32_t)>());
    const uint32_t key_size = internal_key_size - static_cast<uint32_t>(sizeof(uint64_t));
    return {reinterpret_cast<const char*>(payload_data + sizeof(uint32_t)), key_size};
}

ParsedRecordView mem_table::Node::decode() const noexcept
{
    const std::span<const std::byte> buffer{payload_data, payload_size};
    size_t offset = 0;

    const auto internal_key_size = coding::decode_fixed<uint32_t>(buffer.subspan<0, sizeof(uint32_t)>());
    offset += sizeof(uint32_t);

    const uint32_t key_size = internal_key_size - static_cast<uint32_t>(sizeof(uint64_t));
    const std::string_view key(reinterpret_cast<const char*>(payload_data + offset), key_size);
    offset += key_size;

    const auto pack = coding::decode_fixed<uint64_t>(buffer.subspan(offset).first<sizeof(uint64_t)>());
    offset += sizeof(uint64_t);
    const uint64_t seq = pack >> 8U;
    const auto type = static_cast<OperationType>(pack & 0xFFU);

    const auto value_size = coding::decode_fixed<uint32_t>(buffer.subspan(offset).first<sizeof(uint32_t)>());
    offset += sizeof(uint32_t);

    const std::string_view value(reinterpret_cast<const char*>(payload_data + offset), value_size);
    return {key, seq, type, value};
}

int mem_table::random_height() noexcept
{
    int height = 1;
    while (height <= kMaxLevel)
    {
        // xorshift64*
        uint64_t x = rng_state_;
        x ^= x >> 12U;
        x ^= x << 25U;
        x ^= x >> 27U;
        rng_state_ = x;
        // 1/4 branching factor
        if (((x * 0x2545F4914F6CDD1DULL) & 0x3ULL) != 0) break;
        ++height;
    }
    return height;
}

void mem_table::internal_put(const std::string_view key, const uint64_t seq,
                             const OperationType type, const std::string_view value)
{
    std::array<Node*, kMaxLevel + 1> update{};
    update.fill(head_);

    const int cur_top = current_level_.load(std::memory_order_relaxed);
    Node* current = head_;
    for (int i = cur_top; i >= 0; --i)
    {
        while (true)
        {
            Node* next = current->forward[i].load(std::memory_order_relaxed);
            if (next == nullptr) break;
            const std::string_view next_key = next->decode_key();
            const int cmp = next_key.compare(key);
            if (cmp < 0)
            {
                current = next;
            }
            else if (cmp == 0)
            {
                const auto next_view = next->decode();
                if (next_view.seq > seq)
                {
                    current = next;
                }
                else
                {
                    break;
                }
            }
            else
            {
                break;
            }
        }
        update[static_cast<size_t>(i)] = current;
    }

    const int height = random_height();
    const int new_level = height - 1;

    auto* raw_mem = alloc_.allocate_bytes(sizeof(Node), alignof(Node));
    Node* current_node = new (raw_mem) Node(height, key, seq, type, value, alloc_);

    const size_t node_bytes = sizeof(Node) + (static_cast<size_t>(height) * sizeof(std::atomic<Node*>)) +
                              current_node->payload_size;
    usage_.fetch_add(node_bytes, std::memory_order_relaxed);

    // Link bottom-up with release semantics so concurrent readers always observe
    // fully initialized node payloads and lower-level links.
    for (int i = 0; i <= new_level; ++i)
    {
        Node* succ = update[static_cast<size_t>(i)]->forward[i].load(std::memory_order_relaxed);
        current_node->forward[i].store(succ, std::memory_order_relaxed);
        update[static_cast<size_t>(i)]->forward[i].store(current_node, std::memory_order_release);
    }

    if (new_level > cur_top)
    {
        current_level_.store(new_level, std::memory_order_release);
    }
}
