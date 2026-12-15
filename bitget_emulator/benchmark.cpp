#include "frame_handler.hpp"

#include <benchmark/benchmark.h>

#include <cstddef>
#include <cstdint>
#include <fstream>
#include <random>
#include <vector>

#ifndef BITGET_DATA_FILE
#define BITGET_DATA_FILE "bitget.bin"
#endif

namespace
{

// Исходная (неоптимизированная) реализация прототипа для честного сравнения до/после.
template < typename Consumer >
[[nodiscard]] inline auto handle_baseline(unsigned char const * data, std::size_t size, Consumer && consume) noexcept -> std::size_t
{
    constexpr auto base_header_size = 2uz;
    constexpr auto fin              = 0x80u;
    constexpr auto opcode_mask      = 0x0fu;

    auto frame_offset = 0uz;

    while (size - frame_offset >= base_header_size)
    {
        auto const remaining       = size - frame_offset;
        auto const * frame         = data + frame_offset;
        auto const length_code     = frame[1];
        auto header_size           = base_header_size;
        std::uint64_t payload_size = length_code;

        if (length_code >= 126)
        {
            header_size += (length_code == 126 ? 2uz : 8uz);
            if (remaining < header_size) { break; }

            payload_size = 0;
            for (auto i = base_header_size; i < header_size; ++i)
            {
                payload_size = (payload_size << 8) | frame[i];
            }
        }

        if (payload_size > remaining - header_size) { break; }

        switch (frame[0])
        {
            case fin | static_cast<unsigned>(ws::Opcode::text_frame) :
            case fin | static_cast<unsigned>(ws::Opcode::close_frame) :
            case fin | static_cast<unsigned>(ws::Opcode::ping_frame) :
            case fin | static_cast<unsigned>(ws::Opcode::pong_frame) :
            {
                consume(static_cast<ws::Opcode>(frame[0] & opcode_mask), frame + header_size, static_cast<std::size_t>(payload_size));
                break;
            }
            default : break;
        }

        frame_offset += header_size + static_cast<std::size_t>(payload_size);
    }

    return frame_offset;
}

[[nodiscard, gnu::cold]] auto load_file(char const * path) noexcept -> std::vector<unsigned char>
{
    std::ifstream input(path, std::ios::binary | std::ios::ate);

    auto const size = static_cast<std::size_t>(input.tellg());
    input.seekg(0);

    std::vector<unsigned char> buffer(size);
    input.read(reinterpret_cast<char *>(buffer.data()), static_cast<std::streamsize>(size));

    return buffer;
}

// Синтетический поток со случайным чередованием коротких (<126) и расширенных (126) фреймов
// — худший случай для предсказателя переходов.
[[nodiscard, gnu::cold]] auto make_mixed_stream(std::size_t frame_count) noexcept -> std::vector<unsigned char>
{
    std::mt19937_64 rng(12345);
    std::uniform_int_distribution<std::size_t> small_len(4, 120);
    std::uniform_int_distribution<std::size_t> ext_len(126, 512);
    std::uniform_int_distribution<int> kind_dist(0, 1);

    std::vector<unsigned char> out;
    out.reserve(frame_count * 260);

    for (auto i = 0uz; i < frame_count; ++i)
    {
        if (kind_dist(rng) == 0)
        {
            auto const len = small_len(rng);
            out.push_back(0x81);
            out.push_back(static_cast<unsigned char>(len));
            out.resize(out.size() + len, 'x');
        }
        else
        {
            auto const len = ext_len(rng);
            out.push_back(0x81);
            out.push_back(126);
            out.push_back(static_cast<unsigned char>((len >> 8) & 0xff));
            out.push_back(static_cast<unsigned char>(len & 0xff));
            out.resize(out.size() + len, 'y');
        }
    }

    return out;
}

[[nodiscard, gnu::cold]] auto make_chunks(std::size_t total_size) noexcept -> std::vector<std::size_t>
{
    std::mt19937_64 rng(1);
    std::uniform_int_distribution<std::size_t> dist(1, 1024);
    std::vector<std::size_t> chunks;
    auto pos = 0uz;
    while (pos < total_size)
    {
        auto const step = dist(rng);
        auto const rem  = total_size - pos;
        auto const take = (step < rem ? step : rem);
        chunks.push_back(take);
        pos += take;
    }
    return chunks;
}

struct BenchData final
{
    static constexpr std::size_t mixed_frames = 2000uz;

    std::vector<unsigned char> bitget        = load_file(BITGET_DATA_FILE);
    std::vector<std::size_t>   bitget_chunks = make_chunks(bitget.size());
    std::size_t                bitget_frames = count_frames(bitget);

    std::vector<unsigned char> mixed        = make_mixed_stream(mixed_frames);
    std::vector<std::size_t>   mixed_chunks = make_chunks(mixed.size());

    [[nodiscard, gnu::cold]] static auto count_frames(std::vector<unsigned char> const & data) noexcept -> std::size_t
    {
        auto count = 0uz;
        [[maybe_unused]] auto const consumed = ws::handle(
            data.data(), data.size(),
            [&](ws::Opcode, unsigned char const *, std::size_t) noexcept
            {
                ++count;
            }
        );
        return count;
    }
};

[[nodiscard, gnu::cold]] auto bench_data() noexcept -> BenchData const &
{
    static BenchData const instance;
    return instance;
}

struct BaselineHandler final
{
    template < typename Consumer >
    [[nodiscard]] auto operator()(unsigned char const * data, std::size_t size, Consumer && consume) const noexcept -> std::size_t
    {
        return handle_baseline(data, size, consume);
    }
};

struct OptimizedHandler final
{
    template < typename Consumer >
    [[nodiscard, gnu::hot]] auto operator()(unsigned char const * data, std::size_t size, Consumer && consume) const noexcept -> std::size_t
    {
        return ws::handle(data, size, consume);
    }
};

[[gnu::cold]] auto set_frame_metrics(benchmark::State & state, std::size_t frames_per_iter, std::size_t bytes_per_iter) noexcept -> void
{
    auto const iters = static_cast<std::int64_t>(state.iterations());
    state.SetItemsProcessed(iters * static_cast<std::int64_t>(frames_per_iter));
    state.SetBytesProcessed(iters * static_cast<std::int64_t>(bytes_per_iter));
    state.counters["time/frame"] = benchmark::Counter(
        static_cast<double>(frames_per_iter),
        benchmark::Counter::kIsIterationInvariantRate | benchmark::Counter::kInvert
    );
}

template < typename Handler >
[[gnu::hot]] auto bench_whole(benchmark::State & state, std::vector<unsigned char> const & data, std::size_t frames_per_iter) noexcept -> void
{
    Handler const handler;
    for (auto _ : state)
    {
        std::size_t acc = 0;
        auto consumed = handler(data.data(), data.size(), [&](ws::Opcode op, unsigned char const * p, std::size_t len) noexcept
        {
            acc += static_cast<std::size_t>(op) + len + p[0];
        });
        benchmark::DoNotOptimize(acc);
        benchmark::DoNotOptimize(consumed);
    }

    set_frame_metrics(state, frames_per_iter, data.size());
}

template < typename Handler >
[[gnu::hot]] auto bench_chunked(
    benchmark::State & state,
    std::vector<unsigned char> const & data,
    std::vector<std::size_t> const & chunks,
    std::size_t frames_per_iter
) noexcept -> void
{
    Handler const handler;
    for (auto _ : state)
    {
        std::size_t acc = 0;
        auto begin = 0uz;
        auto end   = 0uz;
        for (auto const step : chunks)
        {
            end += step;
            begin += handler(data.data() + begin, end - begin, [&](ws::Opcode op, unsigned char const * p, std::size_t len) noexcept
            {
                acc += static_cast<std::size_t>(op) + len + p[0];
            });
        }
        benchmark::DoNotOptimize(acc);
        benchmark::DoNotOptimize(begin);
    }

    set_frame_metrics(state, frames_per_iter, data.size());
}

auto BM_BitgetWhole_Baseline(benchmark::State & state) noexcept -> void
{
    auto const & d = bench_data();
    bench_whole<BaselineHandler>(state, d.bitget, d.bitget_frames);
}

auto BM_BitgetWhole_Optimized(benchmark::State & state) noexcept -> void
{
    auto const & d = bench_data();
    bench_whole<OptimizedHandler>(state, d.bitget, d.bitget_frames);
}

auto BM_BitgetChunked_Baseline(benchmark::State & state) noexcept -> void
{
    auto const & d = bench_data();
    bench_chunked<BaselineHandler>(state, d.bitget, d.bitget_chunks, d.bitget_frames);
}

auto BM_BitgetChunked_Optimized(benchmark::State & state) noexcept -> void
{
    auto const & d = bench_data();
    bench_chunked<OptimizedHandler>(state, d.bitget, d.bitget_chunks, d.bitget_frames);
}

auto BM_MixedWhole_Baseline(benchmark::State & state) noexcept -> void
{
    auto const & d = bench_data();
    bench_whole<BaselineHandler>(state, d.mixed, BenchData::mixed_frames);
}

auto BM_MixedWhole_Optimized(benchmark::State & state) noexcept -> void
{
    auto const & d = bench_data();
    bench_whole<OptimizedHandler>(state, d.mixed, BenchData::mixed_frames);
}

auto BM_MixedChunked_Baseline(benchmark::State & state) noexcept -> void
{
    auto const & d = bench_data();
    bench_chunked<BaselineHandler>(state, d.mixed, d.mixed_chunks, BenchData::mixed_frames);
}

auto BM_MixedChunked_Optimized(benchmark::State & state) noexcept -> void
{
    auto const & d = bench_data();
    bench_chunked<OptimizedHandler>(state, d.mixed, d.mixed_chunks, BenchData::mixed_frames);
}

BENCHMARK(BM_BitgetWhole_Baseline);
BENCHMARK(BM_BitgetWhole_Optimized);
BENCHMARK(BM_BitgetChunked_Baseline);
BENCHMARK(BM_BitgetChunked_Optimized);
BENCHMARK(BM_MixedWhole_Baseline);
BENCHMARK(BM_MixedWhole_Optimized);
BENCHMARK(BM_MixedChunked_Baseline);
BENCHMARK(BM_MixedChunked_Optimized);

} // namespace
