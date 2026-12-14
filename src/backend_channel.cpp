#include "redis_proxy/backend_channel.h"

#include <algorithm>
#include <array>
#include <limits>
#include <unordered_set>
#include <utility>
#include <vector>

#include "co_routine.h"
#include "conn_util/socket_utils.h"
#include "task.h"

namespace redis_proxy {

BackendChannel::BackendChannel(Endpoint endpoint, BlockPool* pool, uint32_t* activity_counter)
    : endpoint_(std::move(endpoint)), redis_in_(pool), activity_counter_(activity_counter) {}

bool BackendChannel::submit(ReplySink* owner, BufferChain bytes, uint32_t command_count) {
  if (!isHealthy() || command_count == 0) return false;
  write_queue_.push_back({owner, std::move(bytes), command_count});
  queued_commands_ += command_count;
  writer_signal_.notify();
  return true;
}

void BackendChannel::detachOwner(ReplySink* owner) {
  for (auto it = write_queue_.begin(); it != write_queue_.end();) {
    if (it->owner == owner) {
      queued_commands_ -= it->command_count;
      it = write_queue_.erase(it);
    } else {
      ++it;
    }
  }
  // Started batches still occupy slots in Redis's ordered reply stream.
  for (auto& pending : pending_queue_) {
    if (pending.owner == owner) pending.owner = nullptr;
  }
}

std::size_t BackendChannel::queuedCommandCount() const { return queued_commands_; }
bool BackendChannel::isHealthy() const { return state_ == State::kReady; }
bool BackendChannel::isStopped() const { return state_ == State::kStopped; }

Status BackendChannel::connectOnce() {
  int fd = conn_util::CreateTcpClientSocket();
  if (fd < 0) return Status::IoError("socket failed");
  socket_.reset(fd);
  return socket_.connectTo(endpoint_, config_.connect_timeout_ms);
}

void BackendChannel::dispatchReply(BufferChain reply) {
  if (pending_queue_.empty()) {
    failConnection(Status::ProtocolError("unexpected redis reply"));
    return;
  }
  auto& pending = pending_queue_.front();
  ReplySink* owner = pending.owner;
  if (--pending.remaining_replies == 0) pending_queue_.pop_front();
  --queued_commands_;
  // The callback may detach its owner; no queue references survive it.
  if (owner) owner->onBackendReply(std::move(reply));
}

void BackendChannel::failConnection(const Status& status) {
  if (state_ != State::kReady) return;
  state_ = State::kClosing;
  socket_.shutdown();
  writer_signal_.notify();
  std::unordered_set<ReplySink*> seen;
  std::vector<ReplySink*> owners;
  for (const auto& batch : write_queue_) {
    if (batch.owner && seen.insert(batch.owner).second) owners.push_back(batch.owner);
  }
  for (const auto& batch : pending_queue_) {
    if (batch.owner && seen.insert(batch.owner).second) owners.push_back(batch.owner);
  }
  write_queue_.clear();
  pending_queue_.clear();
  queued_commands_ = 0;
  for (auto* owner : owners) owner->onBackendFailure(status);
}

void BackendChannel::start(const Config& config) {
  if (!isStopped()) return;
  config_ = config;
  const std::size_t base_frame_limit =
      std::max({config.max_request_bytes, config.max_bulk_bytes, config.max_client_output_bytes});
  constexpr std::size_t kReplyFramingSlack = 64;
  const std::size_t max_reply_frame_bytes =
      base_frame_limit > std::numeric_limits<std::size_t>::max() - kReplyFramingSlack
          ? std::numeric_limits<std::size_t>::max()
          : base_frame_limit + kReplyFramingSlack;
  reply_parser_.setLimits(config.max_bulk_bytes, config.max_array_elements, 8,
                          max_reply_frame_bytes);
  stop_requested_ = false;
  state_ = State::kConnecting;
  co::schedule(co::make_task([this] { run(); }));
}

void BackendChannel::stop() {
  stop_requested_ = true;
  failConnection(Status::Closed("backend stopped"));
  socket_.shutdown();
  writer_signal_.notify();
}

void BackendChannel::run() {
  while (!stop_requested_) {
    state_ = State::kConnecting;
    Status st = connectOnce();
    if (st.ok() && !stop_requested_) {
      state_ = State::kReady;
      reader_done_ = false;
      co::schedule(co::make_task([this] {
        readerLoop();
        reader_done_ = true;
        writer_signal_.notify();
      }));
      writerLoop();
      while (!reader_done_) writer_signal_.wait();
    }
    // Shutdown wakes I/O; close/reuse only after both directions have exited.
    socket_.close();
    redis_in_.clear();
    if (!stop_requested_) co::co_poll(nullptr, 0, 100);
  }
  state_ = State::kStopped;
}

void BackendChannel::writerLoop() {
  while (isHealthy()) {
    if (write_queue_.empty()) {
      writer_signal_.wait();
      continue;
    }
    std::size_t written = 0;
    if (write_queue_.size() > 1) {
      std::array<const BufferChain*, 64> chains;
      const auto count = std::min(chains.size(), write_queue_.size());
      for (std::size_t i = 0; i < count; ++i) chains[i] = &write_queue_[i].bytes;
      Status st = socket_.tryWrite(chains.data(), count, &written);
      if (!st.ok()) {
        failConnection(st);
        break;
      }
    }
    // tryWrite cannot yield. Publish reply slots before any reader or detach can run.
    // If the socket was full, claim just the front batch as in the single-batch path.
    do {
      auto batch = std::move(write_queue_.front());
      write_queue_.pop_front();
      pending_queue_.push_back(
          {batch.owner, batch.command_count, std::chrono::steady_clock::now()});
      if (written < batch.bytes.size()) {
        Status st = socket_.writeRemaining(batch.bytes, written, config_.write_timeout_ms);
        if (!st.ok()) failConnection(st);
        break;
      }
      written -= batch.bytes.size();
    } while (written != 0);
  }
}

void BackendChannel::readerLoop() {
  bool wait_before_read = false;
  auto last_read_at = std::chrono::steady_clock::now();
  int wait_timeout_ms = config_.read_timeout_ms;
  while (isHealthy()) {
    bool filled = false;
    bool timed_out = false;
    Status st =
        socket_.readSome(&redis_in_, wait_timeout_ms, wait_before_read, &filled, &timed_out);
    if (!isHealthy()) break;
    if (!st.ok()) {
      if (timed_out) {
        if (pending_queue_.empty() && redis_in_.readableBytes() == 0) {
          wait_before_read = true;
          wait_timeout_ms = config_.read_timeout_ms;
          continue;
        }
        const auto anchor = pending_queue_.empty()
                                ? last_read_at
                                : std::max(pending_queue_.front().sent_at, last_read_at);
        const auto deadline = anchor + std::chrono::milliseconds(config_.read_timeout_ms);
        const auto now = std::chrono::steady_clock::now();
        if (now < deadline) {
          const auto remaining_ms =
              std::chrono::duration_cast<std::chrono::milliseconds>(deadline - now).count();
          wait_timeout_ms = remaining_ms > 0 ? static_cast<int>(remaining_ms) : 1;
          wait_before_read = true;
          continue;
        }
      }
      failConnection(st);
      break;
    }
    last_read_at = std::chrono::steady_clock::now();
    wait_timeout_ms = config_.read_timeout_ms;
    if (activity_counter_) ++(*activity_counter_);
    wait_before_read = !filled;
    while (isHealthy() && redis_in_.readableBytes() > 0) {
      BufferChain reply;
      std::size_t consumed = 0;
      auto ps = reply_parser_.nextReplyFrame(redis_in_, &reply, &consumed);
      if (ps == ParseStatus::kNeedMore) break;
      if (ps != ParseStatus::kOk) {
        failConnection(Status::ProtocolError("bad redis reply"));
        break;
      }
      dispatchReply(std::move(reply));
    }
  }
}

}  // namespace redis_proxy
