#include "frame_handler.hpp"

#include <cstddef>
#include <cstdlib>
#include <fstream>
#include <print>
#include <random>

#ifndef BITGET_DATA_FILE
#define BITGET_DATA_FILE "bitget.bin"
#endif

namespace
{

constexpr auto g_capacity = 1uz << 24;
constexpr auto g_limit    = 1024uz;

unsigned char g_storage[g_capacity];

auto g_total = 0uz;
auto g_begin = 0uz;
auto g_end   = 0uz;

std::mt19937_64 g_engine(1);
std::uniform_int_distribution<std::size_t> g_distribution(1, g_limit);

std::size_t g_frame_counts[static_cast<std::size_t>(ws::Opcode::pong_frame) + 1] = {};

[[gnu::hot]] inline auto arrive() noexcept -> void
{
    auto const count     = g_distribution(g_engine);
    auto const remaining = g_total - g_end;

    g_end += (count < remaining ? count : remaining);
}

[[gnu::hot]] inline auto process() noexcept -> void
{
    auto const count_frame = [](ws::Opcode opcode, unsigned char const *, std::size_t) noexcept
    {
        ++g_frame_counts[static_cast<std::size_t>(opcode)];
    };

    g_begin += ws::handle(g_storage + g_begin, g_end - g_begin, count_frame);
}

} // namespace

int main()
{
    constexpr auto file_name = BITGET_DATA_FILE;

    std::ifstream file(file_name, std::ios::binary | std::ios::ate);

    auto const file_size = static_cast<std::size_t>(file.tellg());

    file.seekg(0);
    file.read(reinterpret_cast<char *>(g_storage), static_cast<std::streamsize>(file_size));

    g_total = file_size;

    auto iterations = 0uz;

    while (g_end < g_total)
    {
        arrive();
        process();
        ++iterations;
    }

    std::print(
        "main : iterations = {}, total = {}, leftover = {}\n"
        "Text: {}  Close: {}  Ping: {}  Pong: {}\n",
        iterations, g_total, g_total - g_begin,
        g_frame_counts[static_cast<std::size_t>(ws::Opcode::text_frame)],
        g_frame_counts[static_cast<std::size_t>(ws::Opcode::close_frame)],
        g_frame_counts[static_cast<std::size_t>(ws::Opcode::ping_frame)],
        g_frame_counts[static_cast<std::size_t>(ws::Opcode::pong_frame)]
    );

    return EXIT_SUCCESS;
}
