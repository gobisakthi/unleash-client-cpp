#ifndef UNLEASH_MURMUR3HASH_H
#define UNLEASH_MURMUR3HASH_H
//-----------------------------------------------------------------------------
// MurmurHash3 was written by Austin Appleby, and is placed in the public
// domain. The author hereby disclaims copyright to this source code.
//-----------------------------------------------------------------------------
#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>

namespace unleash {

void murmurHash3X8632(const uint8_t *key, int len, uint32_t seed, uint32_t *out);

uint32_t normalizedMurmur3(std::string_view key, uint32_t modulus = 100, uint32_t seed = 0);

/**
 * @brief Same as hashing the concatenation of @p parts.
 * Uses a 256-byte stack buffer when total length @c <= 256; otherwise a thread-local fallback string.
 */
uint32_t normalizedMurmur3Join(const std::string_view *parts, std::size_t partCount, uint32_t modulus = 100,
                               uint32_t seed = 0);

}  // namespace unleash

#endif  //UNLEASH_MURMUR3HASH_H
