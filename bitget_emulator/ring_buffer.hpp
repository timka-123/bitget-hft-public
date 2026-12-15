#pragma once

#include <algorithm>
#include <array>
#include <atomic>
#include <cassert>
#include <cstddef>
#include <cstring>
#include <span>

namespace hft {

// Размер кэш-линии: счётчики Producer и Consumer лежат на разных линиях, иначе
// каждый store одного потока сбрасывал бы кэш-линию другого (false sharing).
inline constexpr std::size_t cache_line_size = 64;

// SPSC (Single Producer / Single Consumer) кольцевой буфер байтов.
// Размер должен быть степенью двойки. Счётчики позиций монотонные и не
// обнуляются, поэтому доступны все Capacity байтов (занято write_pos -
// read_pos), а физический индекс вычисляется маской: position & (Capacity - 1).
//
// Producer пользуется только write() и writable().
// Consumer пользуется только peek(), advance(), read_at(), read() и readable().
template <std::size_t Capacity>
class RingBuffer final {
  static_assert(Capacity >= 2);
  static_assert((Capacity & (Capacity - 1)) == 0,
                "RingBuffer capacity must be a power of two");

 public:
  using value_type = unsigned char;
  static constexpr std::size_t capacity = Capacity;

  // Непрерывный участок данных ВНУТРИ кольца (копирования нет).
  // Указатель действителен до вызова advance(): пока байты не освобождены,
  // Producer их не перезапишет.
  struct View final {
    value_type const* data;  // начало участка
    std::size_t size;  // длина: до конца массива либо до позиции записи
    std::size_t available;  // всего доступно Consumer; size < available
                            // означает заворот
  };

  RingBuffer() noexcept = default;
  RingBuffer(RingBuffer const&) = delete;
  auto operator=(RingBuffer const&) -> RingBuffer& = delete;

  // Вызывается только единственным Producer.
  // Возвращает количество записанных байтов (может быть меньше size).
  [[nodiscard]] [[gnu::hot]]
  auto write(value_type const* source,
             std::size_t size) noexcept -> std::size_t {
    auto const write_pos = write_position_.load(std::memory_order_relaxed);
    auto const read_pos = read_position_.load(std::memory_order_acquire);
    auto const available =
        Capacity - static_cast<std::size_t>(write_pos - read_pos);
    auto const count = std::min(size, available);

    if (count == 0) [[unlikely]] {
      return 0;
    }

    auto const index = static_cast<std::size_t>(write_pos) & mask;
    auto const first_part = std::min(count, Capacity - index);

    std::memcpy(storage_.data() + index, source, first_part);
    if (count > first_part) [[unlikely]] {
      std::memcpy(storage_.data(), source + first_part, count - first_part);
    }

    write_position_.store(write_pos + count, std::memory_order_release);
    return count;
  }

  // Вызывается только единственным Consumer.
  // Возвращает непрерывный участок данных прямо в памяти кольца, ничего не
  // копируя и ничего не освобождая. Освободить обработанные байты нужно вызовом
  // advance().
  [[nodiscard]] [[gnu::hot]]
  auto peek() const noexcept -> View {
    auto const read_pos = read_position_.load(std::memory_order_relaxed);
    auto const write_pos = write_position_.load(std::memory_order_acquire);
    auto const available = static_cast<std::size_t>(write_pos - read_pos);
    auto const index = static_cast<std::size_t>(read_pos) & mask;

    return {storage_.data() + index, std::min(available, Capacity - index),
            available};
  }

  // Вызывается только единственным Consumer.
  // Освобождает count байтов (count <= readable()). После этого указатели из
  // peek() на эти байты использовать нельзя: Producer может их перезаписать.
  [[gnu::hot]]
  auto advance(std::size_t count) noexcept -> void {
    auto const read_pos = read_position_.load(std::memory_order_relaxed);
    assert(count <=
           static_cast<std::size_t>(
               write_position_.load(std::memory_order_acquire) - read_pos));
    read_position_.store(read_pos + count, std::memory_order_release);
  }

  // Вызывается только единственным Consumer.
  // Копирует до size байтов, начиная со смещения offset от текущей позиции
  // чтения, не освобождая их.
  [[nodiscard]] [[gnu::cold]]
  auto read_at(std::size_t offset, value_type* destination,
               std::size_t size) const noexcept -> std::size_t {
    auto const read_pos = read_position_.load(std::memory_order_relaxed);
    auto const write_pos = write_position_.load(std::memory_order_acquire);
    auto const available = static_cast<std::size_t>(write_pos - read_pos);

    if (offset >= available) [[unlikely]] {
      return 0;
    }

    auto const count = std::min(size, available - offset);
    auto const index = static_cast<std::size_t>(read_pos + offset) & mask;
    auto const first_part = std::min(count, Capacity - index);

    std::memcpy(destination, storage_.data() + index, first_part);
    if (count > first_part) {
      std::memcpy(destination + first_part, storage_.data(),
                  count - first_part);
    }

    return count;
  }

  // Вызывается только единственным Consumer.
  // Копирующее чтение с освобождением. В горячем пути не используется (там
  // peek/advance), оставлено для простых случаев и тестов.
  [[nodiscard]] [[gnu::cold]]
  auto read(value_type* destination, std::size_t size) noexcept -> std::size_t {
    auto const count = read_at(0, destination, size);
    advance(count);
    return count;
  }

  // Число доступных байтов для Consumer. Вызывается Consumer-потоком.
  [[nodiscard]] [[gnu::hot]]
  auto readable() const noexcept -> std::size_t {
    auto const read_pos = read_position_.load(std::memory_order_relaxed);
    auto const write_pos = write_position_.load(std::memory_order_acquire);
    return static_cast<std::size_t>(write_pos - read_pos);
  }

  // Свободное место для Producer. Вызывается Producer-потоком.
  [[nodiscard]] [[gnu::hot]]
  auto writable() const noexcept -> std::size_t {
    auto const write_pos = write_position_.load(std::memory_order_relaxed);
    auto const read_pos = read_position_.load(std::memory_order_acquire);
    return Capacity - static_cast<std::size_t>(write_pos - read_pos);
  }

 private:
  static constexpr std::size_t mask = Capacity - 1;

  std::array<value_type, Capacity> storage_{};
  alignas(cache_line_size) std::atomic<std::size_t> write_position_{0};
  alignas(cache_line_size) std::atomic<std::size_t> read_position_{0};
};

// ---------------------------------------------------------------------------------------------
// Обработка на месте (Consumer).
//
// Обработчик WebSocket-фреймов принимает НЕПРЕРЫВНЫЙ диапазон памяти, а кольцо
// в конце массива заворачивается. Поэтому:
//   1. Обычный случай: обработчик вызывается прямо на памяти кольца (peek),
//      копирования нет.
//   2. Фрейм лежит частью в конце массива, частью в начале: копируется только
//      он (плюс немного данных за ним) в небольшой линейный буфер scratch, и
//      обработчик вызывается на нём. Это случается примерно раз за один обход
//      кольца.
//
// Байты освобождаются (advance) только после того, как обработчик закончил
// работу: колбэки получают указатели на payload прямо в кольце, и Producer не
// должен успеть их перезаписать.

enum class Step {
  progress,   // обработан хотя бы один фрейм
  starved,    // полного фрейма пока нет: нужно дождаться Producer
  too_large,  // фрейм на завороте не помещается в scratch
};

struct InPlaceStats final {
  std::size_t stitches = 0;  // сколько раз пришлось собирать фрейм на завороте
  std::size_t stitched_bytes = 0;  // сколько байтов при этом скопировано
};

// Сначала копируется небольшой участок: типичный фрейм биржи занимает сотни
// байтов.
inline constexpr std::size_t stitch_probe_size = 2048;

// Handle: (unsigned char const *, std::size_t) -> std::size_t, как ws::handle:
// возвращает число байтов, занятых полными фреймами. Неполный хвост она не
// трогает.
template <std::size_t Capacity, typename Handle>
[[nodiscard, gnu::hot]] inline auto process_in_place(
    RingBuffer<Capacity>& ring, Handle&& handle,
    std::span<unsigned char> scratch,
    InPlaceStats& stats) noexcept(noexcept(handle(static_cast<unsigned char const*>(nullptr),
                                                  std::size_t{0}))) -> Step {
  auto const view = ring.peek();

  if (view.available == 0) [[unlikely]] {
    return Step::starved;
  }

  // 1. На месте, без копирования.
  if (auto const consumed = handle(view.data, view.size); consumed != 0)
      [[likely]] {
    ring.advance(consumed);
    return Step::progress;
  }

  // 2. Весь доступный хвост лежит в одном участке и просто неполный: ждём
  // Producer.
  if (view.size == view.available) [[likely]] {
    return Step::starved;
  }

  // 3. Первый фрейм пересекает конец массива. Собираем его в scratch.
  auto const full = std::min(view.available, scratch.size());
  auto const probe = std::min(full, stitch_probe_size);

  for (auto const window : {probe, full}) {
    auto const copied = ring.read_at(0, scratch.data(), window);
    assert(copied == window);

    if (auto const consumed = handle(scratch.data(), copied); consumed != 0)
        [[likely]] {
      ring.advance(consumed);
      ++stats.stitches;
      stats.stitched_bytes += copied;
      return Step::progress;
    }

    if (window == full) {
      break;
    }
  }

  // В scratch попало всё доступное, а фрейм всё равно неполный: ждём Producer.
  // Иначе фрейм просто больше scratch.
  return full == view.available ? Step::starved : Step::too_large;
}

template <std::size_t Capacity, typename Handle>
[[nodiscard, gnu::hot]] inline auto process_in_place(
    RingBuffer<Capacity>& ring, Handle&& handle,
    std::span<unsigned char> scratch)
    noexcept(noexcept(handle(static_cast<unsigned char const*>(nullptr),
                             std::size_t{0}))) -> Step {
  InPlaceStats unused_stats{};
  return process_in_place(ring, static_cast<Handle&&>(handle), scratch,
                          unused_stats);
}

}  // namespace hft
