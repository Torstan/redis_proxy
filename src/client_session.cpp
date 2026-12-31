#include "redis_proxy/client_session.h"

#include <utility>

#include "co_routine.h"
#include "redis/resp.h"
#include "task.h"

namespace redis_proxy {

ClientSession::ClientSession(int fd, const Config& config, const CommandRules* rules,
                             BackendPool* backend_pool, BlockPool* pool)
    : socket_(fd),
      config_(config),
      rules_(rules),
      backend_pool_(backend_pool),
      pool_(pool),
      client_in_(pool) {
  parser_.setLimits(config.max_bulk_bytes, config.max_array_elements, 8, config.max_request_bytes);
}

void ClientSession::start(std::function<void(ClientSession*)> on_finished) {
  on_finished_ = std::move(on_finished);
  active_loops_ = 2;
  co::schedule(co::make_task([this] {
    readerLoop();
    finishLoop();
  }));
  co::schedule(co::make_task([this] {
    writerLoop();
    finishLoop();
  }));
}

void ClientSession::finishLoop() {
  if (--active_loops_ != 0) return;
  backend_pool_->detachOwner(this);
  socket_.close();
  on_finished_(this);
}

bool ClientSession::submitBatch(BufferChain bytes, uint32_t command_count) {
  if (command_count == 0) return true;
  auto* channel = backend_pool_->submit(this, current_backend_, std::move(bytes), command_count);
  if (channel == nullptr) {
    abort();
    return false;
  }
  current_backend_ = channel;
  pending_replies_ += command_count;
  return true;
}

void ClientSession::readerLoop() {
  while (state_ == State::kOpen) {
    std::size_t parsed = 0;
    std::size_t consumed = 0;
    std::size_t rejected_bytes = 0;
    std::string error;
    ParseStatus ps = ParseStatus::kNeedMore;
    const std::size_t readable = client_in_.readableBytes();
    while (consumed < readable && parsed < config_.max_pipeline_commands_per_read) {
      RespFrameView info;
      ps = parser_.peekFrameView(client_in_, consumed, &info);
      if (ps == ParseStatus::kNeedMore) break;
      if (ps != ParseStatus::kOk) {
        error = "ERR proxy protocol error";
        break;
      }
      Status valid = rules_->validate(info.command_name, info.argc);
      if (!valid.ok()) {
        error = valid.message();
        rejected_bytes = info.consumed;
        break;
      }
      consumed += info.consumed;
      ++parsed;
    }
    if (parsed > 0 &&
        !submitBatch(client_in_.slicePrefix(consumed), static_cast<uint32_t>(parsed))) {
      break;
    }
    if (!error.empty()) {
      if (rejected_bytes == 0) {
        drain(error);
        break;
      }
      client_in_.consume(rejected_bytes);
      while (state_ == State::kOpen && pending_replies_ != 0) {
        reply_signal_.wait();
      }
      if (state_ != State::kOpen) break;
      if (!enqueueError(error)) break;
      continue;
    }
    if (ps == ParseStatus::kOk && client_in_.readableBytes() != 0) {
      // The parsing budget is a scheduling boundary, not a demand for new I/O.
      co::co_poll(nullptr, 0, 1);
      continue;
    }
    const auto res = socket_.readSome(&client_in_, config_.read_timeout_ms);
    if (state_ != State::kOpen) break;
    if (!res.ok()) {
      if (res.closed()) {
        drain(client_in_.readableBytes() == 0 ? "" : "ERR proxy protocol error");
      } else {
        abort();
      }
      break;
    }
  }
}

void ClientSession::writerLoop() {
  while (state_ != State::kAborted) {
    if (client_out_.empty()) {
      if (state_ == State::kDraining && pending_replies_ == 0) {
        if (final_error_.empty()) break;
        const std::string err = std::move(final_error_);
        final_error_.clear();
        if (!enqueueError(err)) break;
      } else {
        output_signal_.wait();
        continue;
      }
    }
    BufferChain reply = std::move(client_out_.front());
    client_out_.pop_front();
    const std::size_t start_offset = std::exchange(front_write_offset_, 0);
    // Output batching is independent of the input parsing budget.
    for (std::size_t count = 1; count < 64 && !client_out_.empty(); ++count) {
      reply.appendChain(std::move(client_out_.front()));
      client_out_.pop_front();
    }
    const std::size_t batch_bytes = reply.size() - start_offset;
    client_out_bytes_ -= batch_bytes;
    in_flight_out_bytes_ = batch_bytes;
    writer_active_ = true;
    const Status st = socket_.writeRemaining(reply, start_offset, config_.write_timeout_ms);
    writer_active_ = false;
    in_flight_out_bytes_ = 0;
    if (!st.ok()) {
      abort();
      break;
    }
  }
}

bool ClientSession::canFitOutput(std::size_t bytes) const noexcept {
  const std::size_t used = client_out_bytes_ + in_flight_out_bytes_;
  return bytes <= config_.max_client_output_bytes &&
         used <= config_.max_client_output_bytes - bytes;
}

bool ClientSession::enqueueOutput(BufferChain bytes) {
  if (state_ == State::kAborted) return false;
  if (!canFitOutput(bytes.size())) {
    abort();
    return false;
  }
  client_out_bytes_ += bytes.size();
  client_out_.push_back(std::move(bytes));
  output_signal_.notify();
  return true;
}

bool ClientSession::enqueueError(std::string_view error) {
  std::string encoded;
  redis::PackError(error, &encoded);
  return enqueueOutput(MakeBufferChain(pool_, encoded));
}

void ClientSession::onBackendReply(BufferChain reply) {
  --pending_replies_;
  if (pending_replies_ == 0) {
    current_backend_ = nullptr;
    reply_signal_.notify();
  }
  // Fast path: when no further pipelined replies are in flight and writerLoop
  // is idle (!writer_active_ && client_out_.empty()), write directly without waking writerLoop.
  if (state_ == State::kOpen && pending_replies_ == 0 && !writer_active_ && client_out_.empty()) {
    if (!canFitOutput(reply.size())) {
      abort();
      return;
    }
    const BufferChain* chain = &reply;
    std::size_t written = 0;
    if (!socket_.tryWrite(&chain, 1, &written).ok()) {
      abort();
      return;
    }
    if (written == reply.size()) return;
    front_write_offset_ = written;
    client_out_bytes_ += reply.size() - written;
    client_out_.push_back(std::move(reply));
    output_signal_.notify();
    return;
  }
  enqueueOutput(std::move(reply));
}

void ClientSession::onBackendFailure(const Status&) { abort(); }

void ClientSession::drain(std::string_view error) {
  if (state_ != State::kOpen) return;
  state_ = State::kDraining;
  final_error_.assign(error);
  socket_.shutdownRead();
  output_signal_.notify();
}

void ClientSession::abort() {
  if (state_ == State::kAborted) return;
  state_ = State::kAborted;
  backend_pool_->detachOwner(this);
  current_backend_ = nullptr;
  pending_replies_ = 0;
  client_out_.clear();
  client_out_bytes_ = 0;
  in_flight_out_bytes_ = 0;
  front_write_offset_ = 0;
  socket_.shutdown();
  output_signal_.notify();
  reply_signal_.notify();
}

}  // namespace redis_proxy
