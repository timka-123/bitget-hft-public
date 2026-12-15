#include "frame_handler.hpp"

#include <gtest/gtest.h>

#include <cstddef>
#include <fstream>
#include <random>
#include <vector>

#ifndef BITGET_DATA_FILE
#define BITGET_DATA_FILE "bitget.bin"
#endif

namespace
{

struct RecordedFrame final
{
    ws::Opcode opcode;
    std::vector<unsigned char> payload;

    [[nodiscard]] auto operator==(RecordedFrame const &) const noexcept -> bool = default;
};

[[nodiscard, gnu::cold]] auto load_file(char const * path) noexcept -> std::vector<unsigned char>
{
    std::ifstream input(path, std::ios::binary | std::ios::ate);

    auto const size = static_cast<std::size_t>(input.tellg());
    input.seekg(0);

    std::vector<unsigned char> buffer(size);
    input.read(reinterpret_cast<char *>(buffer.data()), static_cast<std::streamsize>(size));
    return buffer;
}

} // namespace

TEST(FrameHandler, ProcessesCompleteFramesAndKeepsTheTail)
{
    constexpr unsigned char buffer[] =
    {
        0x81, 2, 'A', 'B',
        0x89, 1, '!',
        0x8a, 1, '!',
        0x88, 0,
    };

    constexpr ws::Opcode opcodes[] =
    {
        ws::Opcode::text_frame,
        ws::Opcode::ping_frame,
        ws::Opcode::pong_frame,
        ws::Opcode::close_frame,
    };
    constexpr std::size_t offsets[] = { 2, 6, 9, 12 };
    constexpr std::size_t lengths[] = { 2, 1, 1, 0 };

    auto count = 0uz;

    auto const consume = [&](ws::Opcode opcode, unsigned char const * payload, std::size_t length)
    {
        ASSERT_LT(count, 4uz);

        EXPECT_EQ(opcodes[count], opcode);
        EXPECT_EQ(buffer + offsets[count], payload);
        EXPECT_EQ(lengths[count], length);

        ++count;
    };

    EXPECT_EQ(0uz, ws::handle(buffer, 1, consume));
    EXPECT_EQ(0uz, count);

    EXPECT_EQ(0uz, ws::handle(buffer, 3, consume));
    EXPECT_EQ(0uz, count);

    auto const consumed = ws::handle(buffer, 8, consume);
    ASSERT_EQ(7uz, consumed);
    EXPECT_EQ(2uz, count);

    auto const remaining = sizeof buffer - consumed;
    EXPECT_EQ(remaining, ws::handle(buffer + consumed, remaining, consume));
    EXPECT_EQ(4uz, count);

    EXPECT_EQ(0uz, ws::handle(buffer + sizeof buffer, 0, consume));
    EXPECT_EQ(4uz, count);
}

TEST(FrameHandler, ReadsExtendedLengthsAcrossByteBoundaries)
{
    constexpr auto first_frame_size  = 4uz + 126;
    constexpr auto second_payload    = 0x0102uz;
    constexpr auto second_frame_size = 4uz + second_payload;

    std::vector<unsigned char> buffer(first_frame_size + second_frame_size, 0);
    buffer[0] = 0x81;
    buffer[1] = 126;
    buffer[2] = 0;
    buffer[3] = 126;

    buffer[first_frame_size]     = 0x81;
    buffer[first_frame_size + 1] = 126;
    buffer[first_frame_size + 2] = 0x01;
    buffer[first_frame_size + 3] = 0x02;

    auto count = 0uz;

    constexpr std::size_t lengths[] = { 126, second_payload };
    constexpr std::size_t offsets[] = { 4, first_frame_size + 4 };

    auto const consume = [&](ws::Opcode opcode, unsigned char const * payload, std::size_t length)
    {
        ASSERT_LT(count, 2uz);

        EXPECT_EQ(ws::Opcode::text_frame, opcode);
        EXPECT_EQ(buffer.data() + offsets[count], payload);
        EXPECT_EQ(lengths[count], length);

        ++count;
    };

    for (auto available = 0uz; available < first_frame_size; ++available)
    {
        ASSERT_EQ(0uz, ws::handle(buffer.data(), available, consume));
        ASSERT_EQ(0uz, count);
    }

    ASSERT_EQ(first_frame_size, ws::handle(buffer.data(), first_frame_size, consume));
    ASSERT_EQ(1uz, count);

    auto const * second_frame = buffer.data() + first_frame_size;

    for (auto available = 0uz; available < second_frame_size; ++available)
    {
        ASSERT_EQ(0uz, ws::handle(second_frame, available, consume));
        ASSERT_EQ(1uz, count);
    }

    EXPECT_EQ(second_frame_size, ws::handle(second_frame, second_frame_size, consume));
    EXPECT_EQ(2uz, count);
}

TEST(FrameHandler, SkipsUnsupportedFramesWithoutLosingTheNextFrame)
{
    constexpr unsigned char buffer[] =
    {
        0x01, 1, 'A',
        0x80, 1, 'B',
        0x82, 2, 0x81, 0,
        0x89, 0,
    };

    auto count = 0uz;

    auto const consume = [&](ws::Opcode opcode, unsigned char const * payload, std::size_t length)
    {
        EXPECT_EQ(ws::Opcode::ping_frame, opcode);
        EXPECT_EQ(buffer + sizeof buffer, payload);
        EXPECT_EQ(0uz, length);

        ++count;
    };

    auto const consumed = ws::handle(buffer, sizeof buffer - 1, consume);
    ASSERT_EQ(sizeof buffer - 2, consumed);
    EXPECT_EQ(0uz, count);

    EXPECT_EQ(2uz, ws::handle(buffer + consumed, sizeof buffer - consumed, consume));
    EXPECT_EQ(1uz, count);
}

TEST(FrameHandler, HandlesShortTailBuffersWithoutOverread)
{
    // Ровно 2 байта: пустой Close.
    {
        std::vector<unsigned char> const buf = { 0x88, 0x00 };
        auto count = 0uz;
        auto const consumed = ws::handle(buf.data(), buf.size(), [&](ws::Opcode op, unsigned char const *, std::size_t len)
        {
            EXPECT_EQ(ws::Opcode::close_frame, op);
            EXPECT_EQ(0uz, len);
            ++count;
        });
        EXPECT_EQ(2uz, consumed);
        EXPECT_EQ(1uz, count);
    }

    // Ровно 3 байта: 1-байтовый Text.
    {
        std::vector<unsigned char> const buf = { 0x81, 0x01, 'Z' };
        auto count = 0uz;
        auto const consumed = ws::handle(buf.data(), buf.size(), [&](ws::Opcode op, unsigned char const * p, std::size_t len)
        {
            EXPECT_EQ(ws::Opcode::text_frame, op);
            ASSERT_EQ(1uz, len);
            EXPECT_EQ('Z', p[0]);
            ++count;
        });
        EXPECT_EQ(3uz, consumed);
        EXPECT_EQ(1uz, count);
    }

    // Ровно 3 байта: 2-байтовый Ping + 1 байт обрубка следующего фрейма.
    {
        std::vector<unsigned char> const buf = { 0x89, 0x00, 0x81 };
        auto count = 0uz;
        auto const consumed = ws::handle(buf.data(), buf.size(), [&](ws::Opcode op, unsigned char const *, std::size_t len)
        {
            EXPECT_EQ(ws::Opcode::ping_frame, op);
            EXPECT_EQ(0uz, len);
            ++count;
        });
        EXPECT_EQ(2uz, consumed);
        EXPECT_EQ(1uz, count);
    }

    // Ровно 3 байта: обрубок расширенного заголовка (126 и 127).
    {
        std::vector<unsigned char> const buf126 = { 0x81, 126, 0x00 };
        std::vector<unsigned char> const buf127 = { 0x81, 127, 0x00 };
        auto const noop = [](ws::Opcode, unsigned char const *, std::size_t) { FAIL(); };
        EXPECT_EQ(0uz, ws::handle(buf126.data(), buf126.size(), noop));
        EXPECT_EQ(0uz, ws::handle(buf127.data(), buf127.size(), noop));
    }

    // Биржа не присылает 127-фреймы: обработчик безопасно останавливается без зацикливания.
    {
        std::vector<unsigned char> const buf = { 0x81, 127, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff };
        auto const noop = [](ws::Opcode, unsigned char const *, std::size_t) { FAIL(); };
        EXPECT_EQ(0uz, ws::handle(buf.data(), buf.size(), noop));
    }
}

TEST(FrameHandler, MatchesWholeBufferOnRealBitgetDumpWithArbitraryChunks)
{
    auto const data = load_file(BITGET_DATA_FILE);
    ASSERT_FALSE(data.empty()) << "Failed to load " << BITGET_DATA_FILE;

    std::vector<RecordedFrame> expected;
    auto const expected_consumed = ws::handle(
        data.data(), data.size(),
        [&](ws::Opcode opcode, unsigned char const * payload, std::size_t length)
        {
            expected.push_back({ opcode, { payload, payload + length } });
        }
    );

    ASSERT_EQ(data.size(), expected_consumed);
    ASSERT_EQ(120uz, expected.size());

    auto const verify_chunked = [&](auto next_chunk_size)
    {
        std::vector<RecordedFrame> actual;
        auto begin = 0uz;
        auto end   = 0uz;

        while (end < data.size())
        {
            auto const step      = next_chunk_size();
            auto const remaining = data.size() - end;
            end += (step < remaining ? step : remaining);

            begin += ws::handle(
                data.data() + begin, end - begin,
                [&](ws::Opcode opcode, unsigned char const * payload, std::size_t length)
                {
                    actual.push_back({ opcode, { payload, payload + length } });
                }
            );
        }

        EXPECT_EQ(expected_consumed, begin);
        EXPECT_EQ(expected, actual);
    };

    verify_chunked([] { return 1uz; });
    verify_chunked([] { return 2uz; });
    verify_chunked([] { return 7uz; });

    std::mt19937_64 rng(42);
    std::uniform_int_distribution<std::size_t> dist(1, 1024);
    verify_chunked([&] { return dist(rng); });
}
