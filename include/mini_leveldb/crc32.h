#ifndef MINI_LEVELDB_CRC32_H
#define MINI_LEVELDB_CRC32_H

#include <array>
#include <cstddef>
#include <cstdint>
#include <span>
#include <string_view>

namespace coding
{
    namespace detail
    {
        consteval std::array<uint32_t, 256> make_crc32_table() noexcept
        {
            std::array<uint32_t, 256> table{};
            for (uint32_t i = 0; i < 256; ++i)
            {
                uint32_t crc = i;
                for (int j = 0; j < 8; ++j)
                {
                    crc = (crc & 1U) ? ((crc >> 1U) ^ 0xEDB88320U) : (crc >> 1U);
                }
                table[i] = crc;
            }
            return table;
        }

        inline constexpr std::array<uint32_t, 256> kCrc32Table = make_crc32_table();
    } // namespace detail

    inline uint32_t crc32(std::span<const std::byte> data, uint32_t init = 0) noexcept
    {
        uint32_t crc = ~init;
        for (const std::byte b : data)
        {
            const auto byte = static_cast<uint8_t>(b);
            crc = detail::kCrc32Table[(crc ^ byte) & 0xFFU] ^ (crc >> 8U);
        }
        return ~crc;
    }

    inline uint32_t crc32(std::string_view data, uint32_t init = 0) noexcept
    {
        return crc32(std::as_bytes(std::span{data.data(), data.size()}), init);
    }
} // namespace coding

#endif // MINI_LEVELDB_CRC32_H
