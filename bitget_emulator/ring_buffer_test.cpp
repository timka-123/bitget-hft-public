#include "ring_buffer.hpp"

#include <gtest/gtest.h>

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <fstream>
#include <random>
#include <string>
#include <thread>
#include <vector>

#include "frame_handler.hpp"

#ifndef BITGET_DATA_FILE
#define BITGET_DATA_FILE "bitget.bin"
#endif

namespace {

struct RecordedFrame final {
  ws::Opcode opcode;
  std::vector<unsigned char> payload;

  [[nodiscard]] auto operator==(RecordedFrame const &) const noexcept
      -> bool = default;
};

[[nodiscard, gnu::cold]] auto load_file(char const *path) noexcept
    -> std::vector<unsigned char> {
  std::ifstream input(path, std::ios::binary | std::ios::ate);

  auto const size = static_cast<std::size_t>(input.tellg());
  input.seekg(0);

  std::vector<unsigned char> buffer(size);
  input.read(reinterpret_cast<char *>(buffer.data()),
             static_cast<std::streamsize>(size));
  return buffer;
}

// Серверный фрейм (без маски, FIN = 1) с минимальной формой длины.
[[gnu::cold]] auto append_frame(std::vector<unsigned char> &out,
                                unsigned char first, std::size_t length,
                                unsigned char fill) noexcept -> void {
  out.push_back(first);

  if (length < 126) {
    out.push_back(static_cast<unsigned char>(length));
  } else {
    out.push_back(126);
    out.push_back(static_cast<unsigned char>(length >> 8));
    out.push_back(static_cast<unsigned char>(length));
  }

  out.insert(out.end(), length, fill);
}

// Поток из разных фреймов: короткие и расширенные Text, Ping, Pong, Close.
[[nodiscard, gnu::cold]] auto make_stream(std::size_t frame_count,
                                          std::uint32_t seed) noexcept
    -> std::vector<unsigned char> {
  std::mt19937 rng(seed);
  std::uniform_int_distribution<int> kind(0, 9);
  std::uniform_int_distribution<std::size_t> short_length(0, 120);
  std::uniform_int_distribution<std::size_t> long_length(126, 300);
  std::uniform_int_distribution<std::size_t> control_length(0, 100);

  std::vector<unsigned char> out;

  for (auto i = 0uz; i < frame_count; ++i) {
    auto const fill = static_cast<unsigned char>('a' + i % 26);

    switch (kind(rng)) {
      case 0:
        append_frame(out, 0x89, control_length(rng), fill);
        break;
      case 1:
        append_frame(out, 0x8a, control_length(rng), fill);
        break;
      case 2:
        append_frame(out, 0x88, control_length(rng), fill);
        break;
      case 3:
      case 4:
        append_frame(out, 0x81, short_length(rng), fill);
        break;
      default:
        append_frame(out, 0x81, long_length(rng), fill);
        break;
    }
  }

  return out;
}

// Эталон: весь буфер целиком одним вызовом обработчика.
[[nodiscard, gnu::cold]] auto reference_frames(
    std::vector<unsigned char> const &data) noexcept
    -> std::vector<RecordedFrame> {
  std::vector<RecordedFrame> frames;

  auto const consumed = ws::handle(
      data.data(), data.size(),
      [&](ws::Opcode opcode, unsigned char const *payload, std::size_t length) {
        frames.push_back({opcode, {payload, payload + length}});
      });

  EXPECT_EQ(data.size(), consumed);

  return frames;
}

struct PipelineResult final {
  std::vector<RecordedFrame> frames;
  hft::InPlaceStats stats;
  std::size_t leftover = 0;
  bool too_large = false;
};

// Один поток по очереди играет роли Producer и Consumer, что даёт
// детерминированный результат: Producer пишет порцию, Consumer разбирает всё,
// что готово.
template <std::size_t Capacity>
[[nodiscard, gnu::cold]] auto run_pipeline(
    std::vector<unsigned char> const &data, std::uint32_t seed,
    std::size_t max_chunk, std::size_t scratch_size) noexcept
    -> PipelineResult {
  PipelineResult result;

  hft::RingBuffer<Capacity> ring;
  std::vector<unsigned char> scratch(scratch_size);

  auto const handle = [&](unsigned char const *bytes,
                          std::size_t size) noexcept {
    return ws::handle(
        bytes, size,
        [&](ws::Opcode opcode, unsigned char const *payload,
            std::size_t length) noexcept {
          // Payload читается внутри колбэка: до advance() он ещё лежит в
          // кольце.
          result.frames.push_back({opcode, {payload, payload + length}});
        });
  };

  std::mt19937 rng(seed);
  std::uniform_int_distribution<std::size_t> chunk(1, max_chunk);

  auto offset = 0uz;

  for (auto guard = 0uz; guard < 50'000'000uz; ++guard) {
    if (offset < data.size()) {
      offset += ring.write(data.data() + offset,
                           std::min(chunk(rng), data.size() - offset));
    }

    auto step = hft::Step::progress;

    while (step == hft::Step::progress) {
      step = hft::process_in_place(ring, handle, scratch, result.stats);
    }

    if (step == hft::Step::too_large) {
      result.too_large = true;
      break;
    }

    if (offset == data.size()) {
      break;
    }
  }

  result.leftover = ring.readable();

  return result;
}

}  // namespace

TEST(RingBuffer, WritesReadsAndWrapsAround) {
  hft::RingBuffer<8> ring;

  EXPECT_EQ(0uz, ring.readable());
  EXPECT_EQ(8uz, ring.writable());

  unsigned char const first[] = {1, 2, 3, 4, 5, 6};
  EXPECT_EQ(6uz, ring.write(first, 6));

  unsigned char out[8] = {};
  ASSERT_EQ(4uz, ring.read(out, 4));
  EXPECT_EQ(1, out[0]);
  EXPECT_EQ(4, out[3]);

  // В кольце осталось 2 байта, свободно 6. Позиция записи на индексе 6:
  // два байта лягут в конец массива, остальные четыре в начало.
  unsigned char const second[] = {7, 8, 9, 10, 11, 12};
  EXPECT_EQ(6uz, ring.write(second, 6));
  EXPECT_EQ(0uz, ring.writable());
  EXPECT_EQ(0uz, ring.write(second, 1));  // кольцо полно

  ASSERT_EQ(8uz, ring.read(out, 8));
  for (auto i = 0; i < 8; ++i) {
    EXPECT_EQ(5 + i, out[i]);
  }

  EXPECT_EQ(0uz, ring.readable());
}

TEST(RingBuffer, PeekIsContiguousInPlaceAndReadAtCrossesTheEnd) {
  hft::RingBuffer<8> ring;

  unsigned char const fill[] = {0, 0, 0, 0, 0};
  ASSERT_EQ(5uz, ring.write(fill, 5));
  ring.advance(5);  // позиции чтения и записи = 5

  unsigned char const data[] = {10, 11, 12, 13, 14, 15};
  ASSERT_EQ(6uz, ring.write(data, 6));  // 3 байта в конце массива, 3 в начале

  auto const view = ring.peek();
  EXPECT_EQ(6uz, view.available);
  EXPECT_EQ(3uz, view.size);  // непрерывный участок кончается на конце массива
  EXPECT_EQ(10, view.data[0]);
  EXPECT_EQ(12, view.data[2]);

  unsigned char out[6] = {};
  EXPECT_EQ(6uz, ring.read_at(0, out, 6));  // read_at склеивает оба куска
  for (auto i = 0; i < 6; ++i) {
    EXPECT_EQ(10 + i, out[i]);
  }

  EXPECT_EQ(3uz, ring.read_at(3, out, 6));  // со смещением, до конца данных
  EXPECT_EQ(13, out[0]);
  EXPECT_EQ(0uz, ring.read_at(6, out, 1));

  EXPECT_EQ(6uz, ring.readable());  // read_at ничего не освобождает

  ring.advance(3);
  auto const rest = ring.peek();
  EXPECT_EQ(3uz, rest.size);  // теперь участок начинается с индекса 0
  EXPECT_EQ(13, rest.data[0]);
}

TEST(InPlace, ProcessesInPlaceWithoutCopyingWhenThereIsNoWrap) {
  hft::RingBuffer<256> ring;
  std::array<unsigned char, 64> scratch{};
  hft::InPlaceStats stats;

  std::vector<unsigned char> stream;
  append_frame(stream, 0x81, 10, 'x');
  ASSERT_EQ(stream.size(), ring.write(stream.data(), stream.size()));

  auto const view = ring.peek();
  unsigned char const *seen = nullptr;

  auto const handle = [&](unsigned char const *bytes, std::size_t size) noexcept {
    return ws::handle(bytes, size,
                      [&](ws::Opcode, unsigned char const *payload,
                          std::size_t) noexcept { seen = payload; });
  };

  EXPECT_EQ(hft::Step::progress,
            hft::process_in_place(ring, handle, scratch, stats));

  EXPECT_EQ(view.data + 2, seen);  // payload указывает прямо внутрь кольца
  EXPECT_EQ(0uz, stats.stitches);
  EXPECT_EQ(0uz, stats.stitched_bytes);
  EXPECT_EQ(hft::Step::starved,
            hft::process_in_place(ring, handle, scratch, stats));
}

TEST(InPlace, IncompleteTailWaitsForTheProducer) {
  hft::RingBuffer<256> ring;
  std::array<unsigned char, 64> scratch{};
  hft::InPlaceStats stats;

  std::vector<unsigned char> stream;
  append_frame(stream, 0x81, 40, 'x');

  auto frames = 0uz;
  auto const handle = [&](unsigned char const *bytes, std::size_t size) noexcept {
    return ws::handle(
        bytes, size,
        [&](ws::Opcode, unsigned char const *, std::size_t) noexcept {
          ++frames;
        });
  };

  ASSERT_EQ(20uz, ring.write(stream.data(), 20));  // только начало фрейма
  EXPECT_EQ(hft::Step::starved,
            hft::process_in_place(ring, handle, scratch, stats));
  EXPECT_EQ(0uz, frames);
  EXPECT_EQ(20uz, ring.readable());  // хвост остался в кольце

  ASSERT_EQ(stream.size() - 20,
            ring.write(stream.data() + 20, stream.size() - 20));
  EXPECT_EQ(hft::Step::progress,
            hft::process_in_place(ring, handle, scratch, stats));
  EXPECT_EQ(1uz, frames);
  EXPECT_EQ(0uz, ring.readable());
}

TEST(InPlace, StitchesOnlyTheFrameThatCrossesTheWrapPoint) {
  hft::RingBuffer<128> ring;
  std::array<unsigned char, 256> scratch{};
  hft::InPlaceStats stats;

  std::vector<unsigned char> filler;
  append_frame(filler, 0x89, 98,
               'f');  // 100 байт: сдвигаем позицию к концу массива
  ASSERT_EQ(100uz, filler.size());

  std::vector<unsigned char> frame;
  append_frame(frame, 0x81, 60,
               'z');  // 62 байта: 28 в конце массива, 34 в начале

  auto count = 0uz;
  std::vector<unsigned char> last_payload;
  auto const handle = [&](unsigned char const *bytes,
                          std::size_t size) noexcept {
    return ws::handle(bytes, size,
                      [&](ws::Opcode opcode, unsigned char const *payload,
                          std::size_t length) noexcept {
                        ++count;
                        if (opcode == ws::Opcode::text_frame) {
                          last_payload.assign(payload, payload + length);
                        }
                      });
  };

  ASSERT_EQ(filler.size(), ring.write(filler.data(), filler.size()));
  ASSERT_EQ(hft::Step::progress,
            hft::process_in_place(ring, handle, scratch, stats));
  ASSERT_EQ(0uz, stats.stitches);

  ASSERT_EQ(frame.size(), ring.write(frame.data(), frame.size()));
  auto const view = ring.peek();
  ASSERT_LT(view.size,
            view.available);  // фрейм действительно разорван концом массива

  EXPECT_EQ(hft::Step::progress,
            hft::process_in_place(ring, handle, scratch, stats));
  EXPECT_EQ(2uz, count);
  EXPECT_EQ(std::vector<unsigned char>(60, 'z'), last_payload);
  EXPECT_EQ(1uz, stats.stitches);
  EXPECT_EQ(frame.size(),
            stats.stitched_bytes);  // скопирован только этот фрейм
  EXPECT_EQ(0uz, ring.readable());
}

TEST(InPlace, ReportsAFrameThatDoesNotFitTheScratchBuffer) {
  hft::RingBuffer<128> ring;
  std::array<unsigned char, 16> small_scratch{};
  hft::InPlaceStats stats;

  std::vector<unsigned char> filler;
  append_frame(filler, 0x89, 98, 'f');

  std::vector<unsigned char> frame;
  append_frame(frame, 0x81, 60, 'z');

  auto const handle = [&](unsigned char const *bytes,
                          std::size_t size) noexcept {
    return ws::handle(
        bytes, size,
        [](ws::Opcode, unsigned char const *, std::size_t) noexcept {});
  };

  ASSERT_EQ(filler.size(), ring.write(filler.data(), filler.size()));
  ASSERT_EQ(hft::Step::progress,
            hft::process_in_place(ring, handle, small_scratch, stats));

  ASSERT_EQ(frame.size(), ring.write(frame.data(), frame.size()));
  EXPECT_EQ(hft::Step::too_large,
            hft::process_in_place(ring, handle, small_scratch, stats));
  EXPECT_EQ(frame.size(), ring.readable());  // ничего не потеряно
}

TEST(InPlace, WaitsWhenTheFrameAtTheWrapPointIsStillIncomplete) {
  hft::RingBuffer<128> ring;
  std::array<unsigned char, 256> scratch{};
  hft::InPlaceStats stats;

  std::vector<unsigned char> filler;
  append_frame(filler, 0x89, 98, 'f');

  std::vector<unsigned char> frame;
  append_frame(frame, 0x81, 60, 'z');

  auto count = 0uz;
  auto const handle = [&](unsigned char const *bytes,
                          std::size_t size) noexcept {
    return ws::handle(
        bytes, size,
        [&](ws::Opcode, unsigned char const *, std::size_t) noexcept {
          ++count;
        });
  };

  ASSERT_EQ(filler.size(), ring.write(filler.data(), filler.size()));
  ASSERT_EQ(hft::Step::progress,
            hft::process_in_place(ring, handle, scratch, stats));
  ASSERT_EQ(1uz, count);

  // 28 байт до конца массива и ещё 10 с начала: заголовок цел, данных не
  // хватает.
  ASSERT_EQ(38uz, ring.write(frame.data(), 38));
  EXPECT_EQ(hft::Step::starved,
            hft::process_in_place(ring, handle, scratch, stats));
  EXPECT_EQ(1uz, count);

  ASSERT_EQ(frame.size() - 38,
            ring.write(frame.data() + 38, frame.size() - 38));
  EXPECT_EQ(hft::Step::progress,
            hft::process_in_place(ring, handle, scratch, stats));
  EXPECT_EQ(2uz, count);
}

TEST(InPlace, MatchesWholeBufferOnRandomStreamsForSeveralRingSizes) {
  for (auto seed = 1u; seed <= 30u; ++seed) {
    auto const data = make_stream(300, seed);
    auto const expected = reference_frames(data);

    auto const check = [&](auto const &result) {
      EXPECT_FALSE(result.too_large);
      EXPECT_EQ(0uz, result.leftover);
      EXPECT_EQ(expected, result.frames);
      return result.stats.stitches;
    };

    auto const max_chunk = 1 + (seed * 37) % 400;
    auto stitches = 0uz;

    stitches += check(run_pipeline<512>(data, seed, max_chunk, 4096));
    stitches += check(run_pipeline<1024>(data, seed + 100, max_chunk, 4096));
    stitches += check(run_pipeline<2048>(data, seed + 200, 1024, 4096));

    EXPECT_GT(stitches, 0uz)
        << "seed " << seed << ": путь со сшивкой на заворте не выполнялся";
  }
}

TEST(InPlace, MatchesWholeBufferOnRealBitgetDump) {
  auto const data = load_file(BITGET_DATA_FILE);
  ASSERT_FALSE(data.empty()) << "Failed to load " << BITGET_DATA_FILE;

  auto const expected = reference_frames(data);

  for (auto const max_chunk : {1uz, 7uz, 300uz, 1024uz}) {
    auto const result = run_pipeline<1024>(data, 42, max_chunk, 4096);

    EXPECT_FALSE(result.too_large);
    EXPECT_EQ(0uz, result.leftover);
    EXPECT_EQ(expected, result.frames);
    EXPECT_GT(result.stats.stitches, 0uz);

    // Сшивка копирует единицы процентов потока, а не весь поток.
    EXPECT_LT(result.stats.stitched_bytes, data.size());
  }
}

TEST(InPlace, KeepsAnIncompleteFinalFrameAsLeftover) {
  auto data = make_stream(20, 7);
  auto const expected = reference_frames(data);

  std::vector<unsigned char> tail;
  append_frame(tail, 0x81, 50, 't');
  data.insert(data.end(), tail.begin(),
              tail.begin() + 10);  // обрубок последнего фрейма

  auto const result = run_pipeline<512>(data, 3, 100, 4096);

  EXPECT_EQ(expected, result.frames);
  EXPECT_EQ(10uz, result.leftover);
}

TEST(InPlace, TwoThreadsDeliverEveryFrameExactlyOnce) {
  auto const dump = load_file(BITGET_DATA_FILE);
  ASSERT_FALSE(dump.empty()) << "Failed to load " << BITGET_DATA_FILE;

  // Запись заканчивается на границе фрейма, поэтому её можно повторять.
  std::vector<unsigned char> data;
  for (auto i = 0uz; i < 60; ++i) {
    data.insert(data.end(), dump.begin(), dump.end());
  }

  std::array<std::size_t, 11> expected_counts{};
  auto expected_payload = 0uz;
  auto const expected_consumed = ws::handle(
      data.data(), data.size(),
      [&](ws::Opcode opcode, unsigned char const *,
          std::size_t length) noexcept {
        ++expected_counts[static_cast<std::size_t>(opcode)];
        expected_payload += length;
      });
  ASSERT_EQ(data.size(), expected_consumed);

  hft::RingBuffer<4096> ring;
  std::vector<unsigned char> scratch(8192);
  hft::InPlaceStats stats;
  std::atomic<bool> done{false};

  std::jthread producer([&] noexcept {
    std::mt19937 rng(1);
    std::uniform_int_distribution<std::size_t> chunk(1, 1024);

    auto offset = 0uz;
    while (offset < data.size()) {
      auto const written = ring.write(
          data.data() + offset, std::min(chunk(rng), data.size() - offset));
      offset += written;
      if (written == 0) {
        std::this_thread::yield();
      }
    }

    done.store(true, std::memory_order_release);
  });

  std::array<std::size_t, 11> counts{};
  auto payload = 0uz;
  auto const handle = [&](unsigned char const *bytes,
                          std::size_t size) noexcept {
    return ws::handle(
        bytes, size,
        [&](ws::Opcode opcode, unsigned char const *,
            std::size_t length) noexcept {
          ++counts[static_cast<std::size_t>(opcode)];
          payload += length;
        });
  };

  for (;;) {
    auto const finished = done.load(std::memory_order_acquire);
    auto const step = hft::process_in_place(ring, handle, scratch, stats);

    ASSERT_NE(hft::Step::too_large, step);

    if (step == hft::Step::progress) {
      continue;
    }
    if (finished) {
      break;
    }

    std::this_thread::yield();
  }

  producer.join();

  EXPECT_EQ(expected_counts, counts);
  EXPECT_EQ(expected_payload, payload);
  EXPECT_EQ(0uz, ring.readable());
  EXPECT_GT(stats.stitches, 0uz);
}
