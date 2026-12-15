#include <algorithm>
#include <array>
#include <atomic>
#include <charconv>
#include <chrono>
#include <cstddef>
#include <cstdlib>
#include <fstream>
#include <print>
#include <random>
#include <string_view>
#include <thread>
#include <vector>

#include "frame_handler.hpp"
#include "ring_buffer.hpp"

#if defined(__x86_64__) || defined(__i386__)
#include <xmmintrin.h>
#endif

#ifndef BITGET_DATA_FILE
#define BITGET_DATA_FILE "bitget.bin"
#endif

namespace {

constexpr auto ring_capacity = 1uz << 20;  // 1 MiB
constexpr auto max_chunk_size = 1024uz;

// Линейный буфер для единственного фрейма на заворте кольца. 128 KiB вмещают
// любой фрейм с 16-битной длиной (до 64 KiB). Типичный фрейм Bitget занимает
// сотни байтов.
constexpr auto scratch_size = 128uz * 1024uz;

hft::RingBuffer<ring_capacity> g_ring;
std::array<unsigned char, scratch_size> g_scratch{};

std::atomic<bool> g_producer_done{false};

// Демо-режим (--delay-ms). Записываются до старта потоков и дальше только
// читаются.
bool g_demo = false;
std::chrono::milliseconds g_delay{0};

// Подсказка процессору, что поток крутится в цикле ожидания.
// x86: PAUSE, ARM: YIELD. Это инструкции, а не системные вызовы.
[[gnu::hot]] inline auto cpu_relax() noexcept -> void {
#if defined(__x86_64__) || defined(__i386__)
  _mm_pause();
#elif defined(__aarch64__)
  asm volatile("yield" ::: "memory");
#endif
}

// Ожидание Producer/Consumer. Данные обычно приходят через
// наносекунды-микросекунды, поэтому сначала крутимся на PAUSE: поток остаётся
// на ядре, без системного вызова и без потери кванта. Если ждать пришлось долго
// (демо с задержкой, один свободный процессор, CI), отдаём процессор
// планировщику через yield(), чтобы второй поток мог поработать.
class Backoff final {
 public:
  [[gnu::hot]] auto wait() noexcept -> void {
    if (spins_ < spin_limit) [[likely]] {
      ++spins_;
      cpu_relax();
    } else {
      std::this_thread::yield();
    }
  }

  [[gnu::hot]] auto reset() noexcept -> void { spins_ = 0; }

 private:
  static constexpr auto spin_limit = 1024u;
  unsigned spins_ = 0;
};

struct Options final {
  char const *file_name = BITGET_DATA_FILE;
  bool demo = false;
  std::chrono::milliseconds delay{0};
};

[[nodiscard, gnu::cold]] auto parse_args(int argc, char *argv[]) noexcept
    -> Options {
  Options options;

  for (auto i = 1; i < argc; ++i) {
    std::string_view const arg = argv[i];

    if (arg == "--delay-ms") {
      long long value = 0;
      std::string_view const text = argv[++i];
      std::from_chars(text.data(), text.data() + text.size(), value);

      options.demo = true;
      options.delay = std::chrono::milliseconds(value);
    } else {
      options.file_name = argv[i];
    }
  }

  return options;
}

[[nodiscard, gnu::cold]] auto load_file(char const *path) noexcept
    -> std::vector<unsigned char> {
  std::ifstream input(path, std::ios::binary | std::ios::ate);

  auto const size = static_cast<std::size_t>(input.tellg());
  input.seekg(0);

  std::vector<unsigned char> data(size);
  input.read(reinterpret_cast<char *>(data.data()),
             static_cast<std::streamsize>(size));

  return data;
}

// Эмулятор сети: отдаёт данные порциями случайной длины, как recv() из сокета.
[[gnu::hot]] auto produce(std::vector<unsigned char> const &data) noexcept
    -> void {
  std::mt19937_64 engine(1);
  std::uniform_int_distribution<std::size_t> distribution(1, max_chunk_size);

  Backoff backoff;
  auto offset = 0uz;
  auto chunk_index = 0uz;

  while (offset < data.size()) {
    auto const requested = std::min(distribution(engine), data.size() - offset);
    auto written = 0uz;

    while (written < requested) {
      auto const count =
          g_ring.write(data.data() + offset + written, requested - written);
      written += count;

      if (count == 0) [[unlikely]] {
        // Кольцо полно: ждём, пока Consumer освободит место.
        backoff.wait();
      } else {
        backoff.reset();
      }
    }

    offset += requested;
    ++chunk_index;

    if (g_demo) [[unlikely]] {
      std::print("produce : chunk {:>3}: +{:>4} bytes, sent {:>5} of {}\n",
                 chunk_index, requested, offset, data.size());

      if (g_delay.count() > 0) {
        std::this_thread::sleep_for(g_delay);
      }
    }
  }

  g_producer_done.store(true, std::memory_order_release);
}

struct ConsumeResult final {
  std::array<std::size_t, static_cast<std::size_t>(ws::Opcode::pong_frame) + 1>
      frame_counts{};
  hft::InPlaceStats stats;
  std::size_t leftover = 0;
};

// Обработчик: ws::handle работает прямо на памяти кольца (см.
// hft::process_in_place).
[[nodiscard, gnu::hot]] auto consume() noexcept -> ConsumeResult {
  ConsumeResult result;
  auto total_frames = 0uz;

  // Payload здесь не читается. Если его нужно использовать, делать это надо
  // внутри колбэка: после advance() указатель недействителен, Producer
  // перезапишет эти байты.
  auto const count_frame = [&](ws::Opcode opcode, unsigned char const *,
                               std::size_t) noexcept {
    ++result.frame_counts[static_cast<std::size_t>(opcode)];
    ++total_frames;
  };

  auto const handle = [&](unsigned char const *data,
                          std::size_t size) noexcept {
    return ws::handle(data, size, count_frame);
  };

  Backoff backoff;

  for (;;) {
    // Сначала флаг завершения, потом обработка: если Producer уже закончил, все
    // его записи видны, и «ничего не готово» означает, что дальше данных не
    // будет.
    auto const done = g_producer_done.load(std::memory_order_acquire);

    auto const readable_before = g_demo ? g_ring.readable() : 0uz;
    auto const frames_before = total_frames;

    auto const step =
        hft::process_in_place(g_ring, handle, g_scratch, result.stats);

    if (step == hft::Step::progress) [[likely]] {
      if (g_demo) [[unlikely]] {
        std::print(
            "consume : ring had {:>4} bytes -> {:>2} frame(s) handled, {} "
            "bytes left\n",
            readable_before, total_frames - frames_before, g_ring.readable());
      }

      backoff.reset();
      continue;
    }

    // Полного фрейма нет. Если Producer закончил, остаток это неполный хвост
    // потока.
    if (done) [[unlikely]] {
      break;
    }

    backoff.wait();
  }

  result.leftover = g_ring.readable();

  return result;
}

}  // namespace

int main(int argc, char *argv[]) {
  auto const options = parse_args(argc, argv);

  g_demo = options.demo;
  g_delay = options.delay;

  auto const data = load_file(options.file_name);

  std::jthread producer_thread([&] noexcept { produce(data); });
  auto const result = consume();

  // jthread присоединится автоматически при выходе из области видимости.
  // Явное join гарантирует завершение Producer до завершения main.
  producer_thread.join();

  auto const total_frames =
      result.frame_counts[static_cast<std::size_t>(ws::Opcode::text_frame)] +
      result.frame_counts[static_cast<std::size_t>(ws::Opcode::close_frame)] +
      result.frame_counts[static_cast<std::size_t>(ws::Opcode::ping_frame)] +
      result.frame_counts[static_cast<std::size_t>(ws::Opcode::pong_frame)];

  std::print(
      "ring_buffer : capacity = {} bytes, leftover = {}\n"
      "Text: {}  Close: {}  Ping: {}  Pong: {}\n",
      ring_capacity, result.leftover,
      result.frame_counts[static_cast<std::size_t>(ws::Opcode::text_frame)],
      result.frame_counts[static_cast<std::size_t>(ws::Opcode::close_frame)],
      result.frame_counts[static_cast<std::size_t>(ws::Opcode::ping_frame)],
      result.frame_counts[static_cast<std::size_t>(ws::Opcode::pong_frame)]);

  std::print(
      "ring_buffer : processed in place, frames stitched at the wrap = {}, "
      "bytes copied = {} of {}\n",
      result.stats.stitches, result.stats.stitched_bytes, data.size());

  std::print("Total input: {} bytes, recognized frames: {}\n", data.size(),
             total_frames);

  return EXIT_SUCCESS;
}
