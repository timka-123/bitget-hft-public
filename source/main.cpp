#include <poll.h>

#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <exception>
#include <fstream>
#include <iostream>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include "bitget_connection.hpp"

namespace {

using namespace std::chrono_literals;

constexpr std::size_t sample_target = 2000;

struct Sample final {
  std::chrono::nanoseconds::rep timestamp_ns;
  std::string json;
};

[[nodiscard]] auto now_ns() -> std::chrono::nanoseconds::rep {
  return std::chrono::duration_cast<std::chrono::nanoseconds>(
             std::chrono::system_clock::now().time_since_epoch())
      .count();
}

auto save_samples(std::vector<Sample> const& samples) -> void {
  std::ofstream out("cpp.jsonl", std::ios::binary | std::ios::trunc);
  if (!out) {
    throw std::runtime_error("cannot open cpp.jsonl");
  }

  for (auto const& sample : samples) {
    out << "{\"timestamp_ns\":" << sample.timestamp_ns
        << ",\"frame\":" << sample.json << "}\n";
  }

  out.close();
  if (!out) {
    throw std::runtime_error("failed to write cpp.jsonl");
  }
}

struct FrameHandler final {
  bitget::Connection& connection;
  bitget::Runtime& runtime;
  std::vector<Sample>& samples;

  auto operator()(ws::Opcode opcode, unsigned char const* payload,
                  std::size_t payload_size) -> void {
    if (opcode == ws::Opcode::text_frame) {
      auto const received_at = now_ns();

      if (samples.size() >= sample_target) {
        return;
      }

      std::string_view const message(reinterpret_cast<char const*>(payload),
                                     payload_size);

      if (message == "ping") {
        bitget::send_ws_frame(connection, 0x1, "pong");
        return;
      }

      auto const first = message.find_first_not_of(" \t\r\n");
      if (first == std::string_view::npos || message[first] != '{') {
        return;
      }

      samples.push_back({received_at, std::string(message)});

      if (samples.size() >= sample_target) {
        runtime.running = false;
      }
      return;
    }

    std::string_view const message(reinterpret_cast<char const*>(payload),
                                   payload_size);

    if (opcode == ws::Opcode::ping_frame) {
      bitget::send_ws_frame(connection, 0xA, message);
    } else if (opcode == ws::Opcode::close_frame) {
      runtime.running = false;
    }
  }
};

struct FrameParser final {
  FrameHandler& handler;

  [[nodiscard]] auto operator()(unsigned char const* data,
                                std::size_t size) -> std::size_t {
    return ws::handle(data, size, handler);
  }
};

enum class RunStatus {
  stopped,
  peer_closed,
  socket_error,
  parser_error,
};

[[nodiscard]] [[gnu::hot]] auto process_available_frames(
    bitget::Runtime& runtime, FrameParser& parser,
    std::span<unsigned char> scratch) -> bool {
  while (runtime.running) {
    auto const step = hft::process_in_place(runtime.ring, parser, scratch);

    if (step == hft::Step::progress) [[likely]] {
      continue;
    }
    if (step == hft::Step::too_large) [[unlikely]] {
      runtime.failure = bitget::Failure::parser_error;
      runtime.running = false;
      return false;
    }
    return true;
  }
  return true;
}

[[nodiscard]] auto run(bitget::Connection& connection,
                       bitget::Runtime& runtime,
                       std::vector<Sample>& samples) -> RunStatus {
  std::vector<unsigned char> scratch(bitget::ring_capacity);
  FrameHandler handler{connection, runtime, samples};
  FrameParser parser{handler};

  if (!process_available_frames(runtime, parser, scratch)) {
    return RunStatus::parser_error;
  }

  auto last_keepalive = std::chrono::steady_clock::now();

  while (runtime.running) {
    auto const now = std::chrono::steady_clock::now();
    if (now - last_keepalive >= 25s) {
      bitget::send_ws_frame(connection, 0x1, "ping");
      last_keepalive = now;
    }

    pollfd descriptor{connection.socket, POLLIN, 0};
    auto const ready = ::poll(&descriptor, 1, 100);

    if (ready < 0) {
      if (errno == EINTR) {
        continue;
      }
      runtime.failure = bitget::Failure::receive_failed;
      return RunStatus::socket_error;
    }
    if (ready == 0) {
      continue;
    }
    if ((descriptor.revents & (POLLERR | POLLHUP | POLLNVAL)) != 0) {
      runtime.failure = bitget::Failure::peer_closed;
      runtime.running = false;
      return RunStatus::peer_closed;
    }
    if ((descriptor.revents & POLLIN) == 0) {
      continue;
    }

    auto const status = bitget::receive_tls_once(connection, runtime);
    if (status == bitget::IoStatus::closed) {
      return RunStatus::peer_closed;
    }
    if (status == bitget::IoStatus::error) {
      return RunStatus::socket_error;
    }
    if (status == bitget::IoStatus::interrupted ||
        status == bitget::IoStatus::timeout) {
      continue;
    }

    if (!process_available_frames(runtime, parser, scratch)) {
      return RunStatus::parser_error;
    }
  }

  return runtime.failure == bitget::Failure::none ? RunStatus::stopped
                                                  : RunStatus::socket_error;
}

[[nodiscard]] [[gnu::cold]] auto run_status_message(RunStatus status) noexcept
    -> std::string_view {
  switch (status) {
    case RunStatus::stopped:
      return "connection stopped";
    case RunStatus::peer_closed:
      return "peer closed the connection";
    case RunStatus::socket_error:
      return "socket or TLS callback error";
    case RunStatus::parser_error:
      return "WebSocket frame parser failed";
  }
  return "unknown runtime error";
}

}  // namespace

int main() {
  bitget::Runtime runtime;
  bitget::Connection connection;
  std::vector<Sample> samples;
  samples.reserve(sample_target);

  try {
    bitget::initialize(connection, runtime);
    bitget::upgrade(connection, runtime);
    bitget::subscribe(connection);
    bitget::verify_subscription(connection, runtime);

    std::cout << "Bitget WebSocket connected; subscription verified\n";
    auto const status = run(connection, runtime, samples);

    if (status != RunStatus::stopped) {
      std::cerr << run_status_message(status) << ": "
                << bitget::failure_message(runtime.failure) << '\n';
      return EXIT_FAILURE;
    }

    save_samples(samples);
    std::cout << "Saved " << samples.size() << " records to cpp.jsonl\n";

    if (samples.size() < sample_target) {
      std::cerr << "capture stopped before reaching the sample target\n";
      return EXIT_FAILURE;
    }
    return EXIT_SUCCESS;
  } catch (std::exception const& exception) {
    std::cerr << "main: " << exception.what() << '\n';
    return EXIT_FAILURE;
  }
}