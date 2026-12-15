#pragma once

#include <arpa/inet.h>
#include <botan/auto_rng.h>
#include <botan/certstor.h>
#include <botan/certstor_system.h>
#include <botan/credentials_manager.h>
#include <botan/ocsp.h>
#include <botan/tls_alert.h>
#include <botan/tls_callbacks.h>
#include <botan/tls_client.h>
#include <botan/tls_policy.h>
#include <botan/tls_server_info.h>
#include <botan/tls_session_manager_memory.h>
#include <botan/tls_version.h>
#include <botan/x509path.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <boost/asio.hpp>
#include <cctype>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <memory>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "frame_handler.hpp"
#include "ring_buffer.hpp"

namespace bitget {

using namespace std::chrono_literals;

inline constexpr std::string_view host = "ws.bitget.com";
inline constexpr std::uint16_t port = 443;
inline constexpr std::string_view path = "/v2/ws/public";
inline constexpr std::string_view symbol = "BTCUSDT";
inline constexpr std::size_t ring_capacity = 1u << 20;

using Ring = hft::RingBuffer<ring_capacity>;

enum class Failure {
  none,
  send_failed,
  receive_failed,
  peer_closed,
  ring_overflow,
  parser_error,
  cold_buffer_failed,
};

struct Runtime final {
  Ring ring;
  bool running = true;
  std::uint64_t text_messages = 0;
  Failure failure = Failure::none;
};

class SystemCredentialsManager final : public Botan::Credentials_Manager {
 public:
  std::vector<Botan::Certificate_Store*> trusted_certificate_authorities(
      std::string const&, std::string const&) override {
    return {&system_store_};
  }

 private:
  Botan::System_Certificate_Store system_store_;
};

class Policy final : public Botan::TLS::Policy {
 public:
  [[nodiscard]] std::vector<std::string> allowed_ciphers() const override {
    return {"AES-128/GCM"};
  }
};

class Callbacks final : public Botan::TLS::Callbacks {
 public:
  Callbacks(int socket, Runtime& runtime) noexcept
      : socket_(socket), runtime_(runtime) {}

  void tls_emit_data(std::span<std::uint8_t const> data) noexcept override {
    while (!data.empty()) {
      auto const sent = ::send(socket_, data.data(), data.size(), MSG_NOSIGNAL);
      if (sent > 0) {
        data = data.subspan(static_cast<std::size_t>(sent));
        continue;
      }
      if (sent < 0 && errno == EINTR) {
        continue;
      }
      runtime_.failure = Failure::send_failed;
      runtime_.running = false;
      return;
    }
  }

  [[gnu::hot]] void tls_record_received(
      std::uint64_t, std::span<std::uint8_t const> data) noexcept override {
    if (!hot_mode_) [[unlikely]] {
      append_cold_data(data);
      return;
    }

    auto const written = runtime_.ring.write(data.data(), data.size());
    if (written != data.size()) [[unlikely]] {
      runtime_.failure = Failure::ring_overflow;
      runtime_.running = false;
    }
  }

  void tls_alert(Botan::TLS::Alert) noexcept override {}

  void tls_verify_cert_chain(
      std::vector<Botan::X509_Certificate> const& certificates,
      std::vector<std::optional<Botan::OCSP::Response>> const& responses,
      std::vector<Botan::Certificate_Store*> const& roots,
      Botan::Usage_Type usage, std::string_view server_name,
      Botan::TLS::Policy const& policy) override {
    auto const result = Botan::x509_path_validate(
        certificates,
        Botan::Path_Validation_Restrictions(
            false, policy.minimum_signature_strength()),
        roots, server_name, usage, tls_current_timestamp(), 1000ms, responses);

    if (!result.successful_validation()) {
      throw std::runtime_error("Certificate validation failed: " +
                               result.result_string());
    }
  }

  [[nodiscard]] auto cold_data() noexcept -> std::vector<std::uint8_t>& {
    return cold_data_;
  }

  auto enable_hot_mode() noexcept -> void { hot_mode_ = true; }

 private:
  [[gnu::cold]] void append_cold_data(
      std::span<std::uint8_t const> data) noexcept {
    try {
      cold_data_.insert(cold_data_.end(), data.begin(), data.end());
    } catch (...) {
      runtime_.failure = Failure::cold_buffer_failed;
      runtime_.running = false;
    }
  }

  int socket_;
  Runtime& runtime_;
  bool hot_mode_ = false;
  std::vector<std::uint8_t> cold_data_;
};

struct Connection final {
  int socket = -1;
  std::shared_ptr<Botan::AutoSeeded_RNG> rng;
  std::shared_ptr<Callbacks> callbacks;
  std::unique_ptr<Botan::TLS::Client> client;

  Connection() = default;
  Connection(Connection const&) = delete;
  auto operator=(Connection const&) -> Connection& = delete;

  ~Connection() {
    client.reset();
    callbacks.reset();
    rng.reset();
    if (socket >= 0) {
      ::close(socket);
    }
  }
};

enum class IoStatus {
  ready,
  timeout,
  interrupted,
  closed,
  error,
};

[[nodiscard]] [[gnu::cold]] inline auto resolve(std::string_view server,
                                                std::uint16_t server_port)
    -> std::vector<boost::asio::ip::tcp::endpoint> {
  boost::asio::io_context context;
  boost::asio::ip::tcp::resolver resolver(context);
  std::vector<boost::asio::ip::tcp::endpoint> endpoints;

  for (auto const& result :
       resolver.resolve(server, std::to_string(server_port))) {
    auto const endpoint = result.endpoint();
    if (endpoint.address().is_v4()) {
      endpoints.push_back(endpoint);
    }
  }

  if (endpoints.empty()) {
    throw std::runtime_error("DNS resolution returned no IPv4 endpoints");
  }
  return endpoints;
}

[[nodiscard]] [[gnu::cold]] inline auto select_fastest_endpoint(
    std::vector<boost::asio::ip::tcp::endpoint> const& endpoints)
    -> boost::asio::ip::tcp::endpoint {
  boost::asio::io_context context;
  std::optional<boost::asio::ip::tcp::endpoint> fastest_endpoint;
  std::optional<std::chrono::steady_clock::duration> min_rtt;

  for (auto const& endpoint : endpoints) {
    try {
      boost::asio::ip::tcp::socket probe(context);
      probe.open(endpoint.protocol());

      auto const started_at = std::chrono::steady_clock::now();
      probe.connect(endpoint);
      auto const rtt = std::chrono::steady_clock::now() - started_at;

      if (!min_rtt || rtt < *min_rtt) {
        min_rtt = rtt;
        fastest_endpoint = endpoint;
      }
    } catch (boost::system::system_error const&) {
      continue;
    }
  }

  if (!fastest_endpoint) {
    throw std::runtime_error("failed to connect to any resolved IPv4 endpoint");
  }
  return *fastest_endpoint;
}

[[nodiscard]] [[gnu::cold]] inline auto make_socket(
    boost::asio::ip::tcp::endpoint const& endpoint) -> int {
  sockaddr_in address{};
  address.sin_family = AF_INET;
  address.sin_port = htons(endpoint.port());
  address.sin_addr.s_addr = htonl(endpoint.address().to_v4().to_uint());

  auto const socket = ::socket(AF_INET, SOCK_STREAM, 0);
  if (socket < 0) {
    throw std::runtime_error("socket(): " + std::string(std::strerror(errno)));
  }

  timeval const timeout{.tv_sec = 5, .tv_usec = 0};
  if (::setsockopt(socket, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout)) <
      0) {
    auto const message =
        "setsockopt(SO_RCVTIMEO): " + std::string(std::strerror(errno));
    ::close(socket);
    throw std::runtime_error(message);
  }

  if (::connect(socket, reinterpret_cast<sockaddr const*>(&address),
                sizeof(address)) < 0) {
    auto const message = "connect(): " + std::string(std::strerror(errno));
    ::close(socket);
    throw std::runtime_error(message);
  }
  return socket;
}

[[nodiscard]] inline auto poll_socket(Connection const& connection,
                                      int timeout_ms) noexcept -> IoStatus {
  pollfd descriptor{connection.socket, POLLIN, 0};
  auto const result = ::poll(&descriptor, 1, timeout_ms);

  if (result == 0) {
    return IoStatus::timeout;
  }
  if (result < 0) {
    return errno == EINTR ? IoStatus::interrupted : IoStatus::error;
  }
  if ((descriptor.revents & (POLLERR | POLLHUP | POLLNVAL)) != 0) {
    return IoStatus::closed;
  }
  return (descriptor.revents & POLLIN) != 0 ? IoStatus::ready
                                            : IoStatus::timeout;
}

[[nodiscard]] [[gnu::hot]] inline auto receive_tls_once(
    Connection& connection, Runtime& runtime) -> IoStatus {
  std::array<std::uint8_t, 64 * 1024> buffer{};
  auto const received =
      ::recv(connection.socket, buffer.data(), buffer.size(), 0);

  if (received > 0) [[likely]] {
    connection.client->received_data(buffer.data(),
                                     static_cast<std::size_t>(received));
    if (!runtime.running) [[unlikely]] {
      return IoStatus::error;
    }
    return IoStatus::ready;
  }
  if (received == 0) {
    runtime.failure = Failure::peer_closed;
    runtime.running = false;
    return IoStatus::closed;
  }
  if (errno == EINTR) {
    return IoStatus::interrupted;
  }
  if (errno == EAGAIN || errno == EWOULDBLOCK) {
    return IoStatus::timeout;
  }
  runtime.failure = Failure::receive_failed;
  runtime.running = false;
  return IoStatus::error;
}

[[nodiscard]] [[gnu::cold]] inline auto receive_tls_with_timeout(
    Connection& connection, Runtime& runtime, int timeout_ms) -> IoStatus {
  auto const status = poll_socket(connection, timeout_ms);
  if (status != IoStatus::ready) {
    return status;
  }
  return receive_tls_once(connection, runtime);
}

[[gnu::cold]] inline auto initialize(Connection& connection,
                                     Runtime& runtime) -> void {
  auto const endpoints = resolve(host, port);
  connection.socket = make_socket(select_fastest_endpoint(endpoints));
  connection.rng = std::make_shared<Botan::AutoSeeded_RNG>();
  connection.callbacks =
      std::make_shared<Callbacks>(connection.socket, runtime);

  connection.client = std::make_unique<Botan::TLS::Client>(
      connection.callbacks,
      std::make_shared<Botan::TLS::Session_Manager_In_Memory>(connection.rng),
      std::make_shared<SystemCredentialsManager>(), std::make_shared<Policy>(),
      connection.rng, Botan::TLS::Server_Information(std::string(host), port),
      Botan::TLS::Protocol_Version::TLS_V12);

  while (!connection.client->is_active()) {
    auto const status = receive_tls_once(connection, runtime);
    if (status == IoStatus::closed || status == IoStatus::error ||
        status == IoStatus::timeout) {
      throw std::runtime_error("TLS handshake failed while receiving data");
    }
  }
  if (!runtime.running) {
    throw std::runtime_error("TLS handshake failed in a callback");
  }
}

[[nodiscard]] [[gnu::cold]] inline auto find_header_end(
    std::vector<std::uint8_t> const& data) -> std::size_t {
  constexpr std::array<std::uint8_t, 4> marker{'\r', '\n', '\r', '\n'};
  auto const it =
      std::search(data.begin(), data.end(), marker.begin(), marker.end());
  if (it == data.end()) {
    return std::string::npos;
  }
  return static_cast<std::size_t>(it - data.begin()) + marker.size();
}

[[nodiscard]] [[gnu::cold]] inline auto lowercase(std::string value)
    -> std::string {
  std::transform(
      value.begin(), value.end(), value.begin(),
      [](unsigned char ch) { return static_cast<char>(std::tolower(ch)); });
  return value;
}

[[gnu::cold]] inline auto upgrade(Connection& connection,
                                  Runtime& runtime) -> void {
  constexpr std::string_view websocket_key = "dGhlIHNhbXBsZSBub25jZQ==";
  constexpr std::string_view expected_accept = "s3pPLMBiTxaQ9kYGzzhZRbK+xOo=";

  auto const request = "GET " + std::string(path) + " HTTP/1.1\r\n" +
                       "Host: " + std::string(host) + "\r\n" +
                       "Upgrade: websocket\r\nConnection: Upgrade\r\n" +
                       "Sec-WebSocket-Key: " + std::string(websocket_key) +
                       "\r\n" + "Sec-WebSocket-Version: 13\r\n\r\n";
  connection.client->send(request);
  if (!runtime.running) {
    throw std::runtime_error("failed to send HTTP Upgrade request");
  }

  auto& cold = connection.callbacks->cold_data();
  auto const deadline = std::chrono::steady_clock::now() + 10s;
  auto header_end = find_header_end(cold);

  while (header_end == std::string::npos) {
    if (std::chrono::steady_clock::now() >= deadline) {
      throw std::runtime_error("timeout waiting for HTTP Upgrade response");
    }
    auto const status = receive_tls_with_timeout(connection, runtime, 500);
    if (status == IoStatus::closed || status == IoStatus::error ||
        !runtime.running) {
      throw std::runtime_error("connection failed during HTTP Upgrade");
    }
    header_end = find_header_end(cold);
  }

  std::string const headers(reinterpret_cast<char const*>(cold.data()),
                            header_end);
  auto const normalized = lowercase(headers);

  if (!(headers.starts_with("HTTP/1.1 101") ||
        headers.starts_with("HTTP/1.0 101"))) {
    throw std::runtime_error("WebSocket Upgrade was rejected: " + headers);
  }

  auto const accept_header =
      "sec-websocket-accept: " + lowercase(std::string(expected_accept));
  if (normalized.find(accept_header) == std::string::npos) {
    throw std::runtime_error(
        "invalid Sec-WebSocket-Accept in Upgrade response");
  }

  cold.erase(cold.begin(),
             cold.begin() + static_cast<std::ptrdiff_t>(header_end));
}

[[nodiscard]] [[gnu::cold]] inline auto make_client_frame(
    std::uint8_t opcode, std::string_view payload,
    Botan::AutoSeeded_RNG& rng) -> std::string {
  std::string frame;
  frame.reserve(payload.size() + 14);
  frame.push_back(static_cast<char>(0x80u | (opcode & 0x0fu)));

  auto const size = payload.size();
  if (size < 126) {
    frame.push_back(static_cast<char>(0x80u | size));
  } else if (size <= 0xffffu) {
    frame.push_back(static_cast<char>(0x80u | 126u));
    frame.push_back(static_cast<char>((size >> 8) & 0xffu));
    frame.push_back(static_cast<char>(size & 0xffu));
  } else {
    frame.push_back(static_cast<char>(0x80u | 127u));
    auto const length = static_cast<std::uint64_t>(size);
    for (int shift = 56; shift >= 0; shift -= 8) {
      frame.push_back(static_cast<char>((length >> shift) & 0xffu));
    }
  }

  std::array<std::uint8_t, 4> mask{};
  rng.randomize(mask.data(), mask.size());
  for (auto const byte : mask) {
    frame.push_back(static_cast<char>(byte));
  }
  for (std::size_t i = 0; i < size; ++i) {
    auto const byte = static_cast<std::uint8_t>(payload[i]) ^ mask[i % 4];
    frame.push_back(static_cast<char>(byte));
  }
  return frame;
}

inline auto send_ws_frame(Connection& connection, std::uint8_t opcode,
                          std::string_view payload) -> void {
  auto const frame = make_client_frame(opcode, payload, *connection.rng);
  connection.client->send(frame);
}

[[gnu::cold]] inline auto subscribe(Connection& connection) -> void {
  constexpr std::string_view request =
      R"({"op":"subscribe","args":[{"instType":"SPOT","channel":"ticker","instId":"BTCUSDT"}]})";
  send_ws_frame(connection, 0x1, request);
}

[[nodiscard]] [[gnu::cold]] inline auto compact_json(std::string_view input)
    -> std::string {
  std::string result;
  result.reserve(input.size());
  bool in_string = false;
  bool escaped = false;

  for (auto const ch : input) {
    if (in_string) {
      result.push_back(ch);
      if (escaped) {
        escaped = false;
      } else if (ch == '\\') {
        escaped = true;
      } else if (ch == '"') {
        in_string = false;
      }
    } else if (ch == '"') {
      in_string = true;
      result.push_back(ch);
    } else if (!std::isspace(static_cast<unsigned char>(ch))) {
      result.push_back(ch);
    }
  }
  return result;
}

[[nodiscard]] [[gnu::cold]] inline auto is_subscribe_ack(
    std::string_view payload) -> bool {
  auto const json = compact_json(payload);
  return json.find(R"("event":"subscribe")") != std::string::npos &&
         json.find(R"("instType":"SPOT")") != std::string::npos &&
         json.find(R"("channel":"ticker")") != std::string::npos &&
         json.find(R"("instId":"BTCUSDT")") != std::string::npos;
}

[[nodiscard]] [[gnu::cold]] inline auto is_error_message(
    std::string_view payload) -> bool {
  auto const json = compact_json(payload);
  return json.find(R"("event":"error")") != std::string::npos;
}

[[gnu::cold]] inline auto append_server_frame(
    Ring& ring, std::string_view payload) -> void {
  std::string frame;
  frame.reserve(payload.size() + 10);
  frame.push_back(static_cast<char>(0x81));

  auto const size = payload.size();
  if (size < 126) {
    frame.push_back(static_cast<char>(size));
  } else if (size <= 0xffffu) {
    frame.push_back(static_cast<char>(126));
    frame.push_back(static_cast<char>((size >> 8) & 0xffu));
    frame.push_back(static_cast<char>(size & 0xffu));
  } else {
    frame.push_back(static_cast<char>(127));
    auto const length = static_cast<std::uint64_t>(size);
    for (int shift = 56; shift >= 0; shift -= 8) {
      frame.push_back(static_cast<char>((length >> shift) & 0xffu));
    }
  }
  frame.append(payload);

  auto const* bytes = reinterpret_cast<unsigned char const*>(frame.data());
  auto const written = ring.write(bytes, frame.size());
  if (written != frame.size()) {
    throw std::runtime_error("initial market data does not fit RingBuffer");
  }
}

struct SubscriptionHandler final {
  Connection& connection;
  std::vector<std::string>& early_market_messages;
  bool acknowledged = false;
  bool server_error = false;
  bool closed = false;

  auto operator()(ws::Opcode opcode, unsigned char const* payload,
                  std::size_t payload_size) -> void {
    std::string_view const message(reinterpret_cast<char const*>(payload),
                                   payload_size);

    if (opcode == ws::Opcode::close_frame) {
      closed = true;
      return;
    }
    if (opcode == ws::Opcode::ping_frame) {
      send_ws_frame(connection, 0xA, message);
      return;
    }
    if (opcode != ws::Opcode::text_frame || message == "pong") {
      return;
    }
    if (message == "ping") {
      send_ws_frame(connection, 0x1, "pong");
    } else if (is_subscribe_ack(message)) {
      acknowledged = true;
    } else if (is_error_message(message)) {
      server_error = true;
    } else {
      early_market_messages.emplace_back(message);
    }
  }
};

[[gnu::cold]] inline auto verify_subscription(Connection& connection,
                                              Runtime& runtime) -> void {
  auto& cold = connection.callbacks->cold_data();
  std::vector<std::string> early_market_messages;
  SubscriptionHandler handler{connection, early_market_messages};
  auto const deadline = std::chrono::steady_clock::now() + 15s;

  while (!handler.acknowledged) {
    while (!cold.empty()) {
      auto const consumed = ws::handle(cold.data(), cold.size(), handler);

      if (handler.closed) {
        throw std::runtime_error(
            "server sent WebSocket Close during subscription");
      }
      if (handler.server_error) {
        throw std::runtime_error(
            "Bitget returned an error for the subscription");
      }
      if (consumed == 0) {
        break;
      }
      cold.erase(cold.begin(),
                 cold.begin() + static_cast<std::ptrdiff_t>(consumed));
    }

    if (handler.acknowledged) {
      break;
    }
    if (std::chrono::steady_clock::now() >= deadline) {
      throw std::runtime_error(
          "timeout waiting for Bitget subscribe acknowledgement");
    }

    auto const status = receive_tls_with_timeout(connection, runtime, 500);
    if (status == IoStatus::closed || status == IoStatus::error ||
        !runtime.running) {
      throw std::runtime_error(
          "connection failed while waiting for subscribe ACK");
    }
  }

  for (auto const& message : early_market_messages) {
    append_server_frame(runtime.ring, message);
  }

  if (!cold.empty()) {
    auto const written = runtime.ring.write(cold.data(), cold.size());
    if (written != cold.size()) {
      throw std::runtime_error(
          "initial WebSocket data does not fit RingBuffer");
    }
    cold.clear();
  }

  connection.callbacks->enable_hot_mode();
}

[[nodiscard]] [[gnu::cold]] inline auto failure_message(
    Failure failure) noexcept -> std::string_view {
  switch (failure) {
    case Failure::none:
      return {};
    case Failure::send_failed:
      return "send() failed while Botan was emitting TLS data";
    case Failure::receive_failed:
      return "recv() failed";
    case Failure::peer_closed:
      return "peer closed the TCP connection";
    case Failure::ring_overflow:
      return "decrypted TLS data does not fit into RingBuffer";
    case Failure::parser_error:
      return "WebSocket frame exceeds the available scratch buffer";
    case Failure::cold_buffer_failed:
      return "could not buffer cold-path TLS data";
  }
  return "unknown connection failure";
}

}  // namespace bitget
