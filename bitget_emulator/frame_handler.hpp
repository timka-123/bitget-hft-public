#pragma once

#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>

namespace ws {

enum class Opcode : std::uint8_t {
  text_frame = 0x1,
  close_frame = 0x8,
  ping_frame = 0x9,
  pong_frame = 0xa,
};

namespace detail {

// Первые два байта типичного фрейма с котировкой Bitget:
// byte 0 = 0x81 (FIN=1, RSV=0, Opcode=Text), byte 1 = 0x7e (MASK=0, length_code=126).
inline constexpr std::uint16_t text_ext16_tag =
    (std::endian::native == std::endian::little) ? 0x7e81u : 0x817eu;

template <typename Consumer>
[[gnu::cold]] inline auto dispatch_slow(
    unsigned first_byte, unsigned char const* payload, std::size_t payload_size,
    Consumer&& consume) noexcept(noexcept(consume(Opcode::text_frame, payload,
                                                  payload_size))) -> void {
  if (first_byte == 0x81u) [[likely]] {
    consume(Opcode::text_frame, payload, payload_size);
    return;
  }

  // Оставшиеся валидные control-фреймы идут подряд: Close (0x88), Ping (0x89), Pong (0x8a).
  auto const ctrl = first_byte - 0x88u;
  if (ctrl <= 2u) [[likely]] {
    consume(static_cast<Opcode>(0x8u + ctrl), payload, payload_size);
  }
}

}  // namespace detail

// data указывает на первый необработанный байт, size задаёт размер доступного диапазона.
// Возвращает число байтов, занятых полными фреймами (включая пропущенные).
template <typename Consumer>
[[nodiscard, gnu::hot]] inline auto handle(
    unsigned char const* data, std::size_t size,
    Consumer&& consume) noexcept(noexcept(consume(Opcode::text_frame, data,
                                                  size))) -> std::size_t {
  auto const* cur = data;
  auto remaining = size;

  while (remaining >= 4uz) {
    std::uint32_t header;
    std::memcpy(&header, cur, sizeof(header));

    // Горячий путь (>96% трафика Bitget): один 32-битный load + одно 16-битное сравнение
    // сразу проверяет FIN=1, RSV=0, Opcode=Text, MASK=0 и length_code=126.
    std::uint16_t tag;
    std::uint16_t ext_raw;
    if constexpr (std::endian::native == std::endian::little) {
      tag = static_cast<std::uint16_t>(header);
      ext_raw = static_cast<std::uint16_t>(header >> 16);
    } else {
      tag = static_cast<std::uint16_t>(header >> 16);
      ext_raw = static_cast<std::uint16_t>(header);
    }

    if (tag == detail::text_ext16_tag) [[likely]] {
      auto const payload_size = static_cast<std::size_t>(
          (std::endian::native == std::endian::little) ? std::byteswap(ext_raw)
                                                       : ext_raw);
      auto const frame_size = 4uz + payload_size;

      if (frame_size > remaining) [[unlikely]] {
        return static_cast<std::size_t>(cur - data);
      }

      consume(Opcode::text_frame, cur + 4, payload_size);
      cur += frame_size;
      remaining -= frame_size;
      continue;
    }

    auto const first_byte = static_cast<unsigned>(cur[0]);
    auto const length_code = static_cast<unsigned>(cur[1]);

    if (length_code < 126u) [[likely]] {
      auto const payload_size = static_cast<std::size_t>(length_code);
      auto const frame_size = 2uz + payload_size;

      if (frame_size > remaining) [[unlikely]] {
        return static_cast<std::size_t>(cur - data);
      }

      detail::dispatch_slow(first_byte, cur + 2, payload_size, consume);
      cur += frame_size;
      remaining -= frame_size;
      continue;
    }

    if (length_code == 126u) [[likely]] {
      auto const payload_size = static_cast<std::size_t>(
          (std::endian::native == std::endian::little) ? std::byteswap(ext_raw)
                                                       : ext_raw);
      auto const frame_size = 4uz + payload_size;

      if (frame_size > remaining) [[unlikely]] {
        return static_cast<std::size_t>(cur - data);
      }

      detail::dispatch_slow(first_byte, cur + 4, payload_size, consume);
      cur += frame_size;
      remaining -= frame_size;
      continue;
    }

    if (remaining < 10uz) {
      return static_cast<std::size_t>(cur - data);
    }

    std::uint64_t ext_len64;
    std::memcpy(&ext_len64, cur + 2, sizeof(ext_len64));
    auto const payload_size = (std::endian::native == std::endian::little)
                                  ? std::byteswap(ext_len64)
                                  : ext_len64;

    if (payload_size > remaining - 10uz) {
      return static_cast<std::size_t>(cur - data);
    }

    auto const payload_sz = static_cast<std::size_t>(payload_size);
    detail::dispatch_slow(first_byte, cur + 10, payload_sz, consume);

    auto const frame_size = 10uz + payload_sz;
    cur += frame_size;
    remaining -= frame_size;
  }

  // Сюда попадаем только при remaining < 4 (0..3 байта): помещается максимум один фрейм (payload 0..1).
  if (remaining >= 2uz) [[unlikely]] {
    auto const payload_size = static_cast<std::size_t>(cur[1]);
    auto const frame_size = 2uz + payload_size;

    if (frame_size <= remaining) [[unlikely]] {
      detail::dispatch_slow(static_cast<unsigned>(cur[0]), cur + 2,
                            payload_size, consume);
      cur += frame_size;
    }
  }

  return static_cast<std::size_t>(cur - data);
}

}  // namespace ws
