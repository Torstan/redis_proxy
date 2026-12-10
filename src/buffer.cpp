#include "redis_proxy/buffer.h"

#include <algorithm>
#include <cstring>
#include <utility>

namespace redis_proxy {

BufferBlock::BufferBlock(BlockPool* pool, std::size_t capacity)
    : pool_(pool), data_(new char[capacity]), capacity_(capacity) {}

BufferBlock::~BufferBlock() = default;

char* BufferBlock::writePtr() { return data_.get() + end_; }

std::size_t BufferBlock::writableBytes() const { return capacity_ - end_; }

const char* BufferBlock::data() const { return data_.get(); }

std::size_t BufferBlock::begin() const { return begin_; }

std::size_t BufferBlock::end() const { return end_; }

std::size_t BufferBlock::size() const { return end_ - begin_; }

std::size_t BufferBlock::capacity() const { return capacity_; }

uint32_t BufferBlock::refcount() const { return refcount_; }

void BufferBlock::advanceEnd(std::size_t n) { end_ += n; }

void BufferBlock::consume(std::size_t n) {
  begin_ = std::min(end_, begin_ + n);
}

void BufferBlock::retain() { ++refcount_; }

void BufferBlock::release() {
  if (--refcount_ == 0) {
    pool_->recycle(this);
  }
}

void BufferBlock::reset() {
  begin_ = 0;
  end_ = 0;
  refcount_ = 1;
}

BufferSlice::BufferSlice(BufferBlock* block, std::size_t offset,
                         std::size_t length, bool add_ref)
    : block_(block), offset_(offset), length_(length) {
  if (block_ && add_ref) {
    block_->retain();
  }
}

BufferSlice BufferSlice::retain(BufferBlock* block, std::size_t offset,
                                std::size_t length) {
  return BufferSlice(block, offset, length, true);
}

BufferSlice::BufferSlice(const BufferSlice& other)
    : BufferSlice(other.block_, other.offset_, other.length_, true) {}

BufferSlice& BufferSlice::operator=(const BufferSlice& other) {
  if (this != &other) {
    reset();
    block_ = other.block_;
    offset_ = other.offset_;
    length_ = other.length_;
    if (block_) {
      block_->retain();
    }
  }
  return *this;
}

BufferSlice::BufferSlice(BufferSlice&& other) noexcept
    : block_(other.block_), offset_(other.offset_), length_(other.length_) {
  other.block_ = nullptr;
  other.length_ = 0;
}

BufferSlice& BufferSlice::operator=(BufferSlice&& other) noexcept {
  if (this != &other) {
    reset();
    block_ = other.block_;
    offset_ = other.offset_;
    length_ = other.length_;
    other.block_ = nullptr;
    other.length_ = 0;
  }
  return *this;
}

BufferSlice::~BufferSlice() { reset(); }

void BufferSlice::reset() {
  if (block_) {
    block_->release();
  }
  block_ = nullptr;
  length_ = 0;
}

const char* BufferSlice::data() const {
  return block_ ? block_->data() + offset_ : nullptr;
}

std::size_t BufferSlice::size() const { return length_; }

bool BufferSlice::empty() const { return length_ == 0; }

BufferChain::BufferChain(BufferChain&& other) noexcept
    : inline_count_(std::exchange(other.inline_count_, 0)),
      overflow_(std::move(other.overflow_)),
      total_(std::exchange(other.total_, 0)) {
  for (std::size_t i = 0; i < inline_count_; ++i) {
    inline_[i] = std::move(other.inline_[i]);
  }
}

BufferChain& BufferChain::operator=(BufferChain&& other) noexcept {
  if (this != &other) {
    for (std::size_t i = 0; i < inline_count_; ++i) {
      inline_[i] = BufferSlice();
    }
    inline_count_ = std::exchange(other.inline_count_, 0);
    for (std::size_t i = 0; i < inline_count_; ++i) {
      inline_[i] = std::move(other.inline_[i]);
    }
    overflow_ = std::move(other.overflow_);
    total_ = std::exchange(other.total_, 0);
  }
  return *this;
}

void BufferChain::append(BufferSlice slice) {
  total_ += slice.size();
  if (inline_count_ < kInlineSlices) {
    inline_[inline_count_++] = std::move(slice);
  } else {
    overflow_.push_back(std::move(slice));
  }
}

void BufferChain::appendChain(BufferChain&& chain) {
  for (std::size_t i = 0; i < chain.inline_count_; ++i) {
    append(std::move(chain.inline_[i]));
  }
  chain.inline_count_ = 0;
  for (auto& slice : chain.overflow_) {
    append(std::move(slice));
  }
  chain.overflow_.clear();
  chain.total_ = 0;
}

std::size_t BufferChain::size() const { return total_; }

bool BufferChain::empty() const { return total_ == 0; }

std::size_t BufferChain::sliceCount() const {
  return inline_count_ + overflow_.size();
}

const BufferSlice& BufferChain::sliceAt(std::size_t index) const {
  return index < kInlineSlices ? inline_[index] : overflow_[index - kInlineSlices];
}

std::string BufferChain::toStringForTest() const {
  std::string out;
  out.reserve(total_);
  const std::size_t count = sliceCount();
  for (std::size_t i = 0; i < count; ++i) {
    const auto& slice = sliceAt(i);
    if (!slice.empty()) {
      out.append(slice.data(), slice.size());
    }
  }
  return out;
}

BlockPool::BlockPool(std::size_t block_size, std::size_t max_free_blocks)
    : block_size_(block_size), max_free_blocks_(max_free_blocks) {}

BufferBlock* BlockPool::acquire() {
  if (free_.empty()) {
    return new BufferBlock(this, block_size_);
  }
  std::unique_ptr<BufferBlock> block = std::move(free_.back());
  free_.pop_back();
  block->reset();
  return block.release();
}

void BlockPool::recycle(BufferBlock* block) {
  if (free_.size() >= max_free_blocks_) {
    delete block;
    return;
  }
  block->reset();
  free_.emplace_back(block);
}

std::size_t BlockPool::blockSize() const { return block_size_; }

std::size_t BlockPool::freeCountForTest() const { return free_.size(); }

IoBuffer::IoBuffer(BlockPool* pool) : pool_(pool) {}

IoBuffer::~IoBuffer() { clear(); }

void IoBuffer::resetLinearized() {
  constexpr std::size_t kMaxRetainedLinearized = 64 * 1024;
  linearized_.clear();
  if (linearized_.capacity() > kMaxRetainedLinearized) {
    std::string().swap(linearized_);
  }
  linearized_offset_ = 0;
  linearized_bytes_ = 0;
}

void IoBuffer::clear() {
  for (auto* block : blocks_) block->release();
  blocks_.clear();
  readable_bytes_ = 0;
  resetLinearized();
}

char* IoBuffer::reserveWritable(std::size_t* writable) {
  if (blocks_.empty() || blocks_.back()->writableBytes() == 0) {
    blocks_.push_back(pool_->acquire());
  }
  *writable = blocks_.back()->writableBytes();
  return blocks_.back()->writePtr();
}

void IoBuffer::commitWrite(std::size_t n) {
  blocks_.back()->advanceEnd(n);
  readable_bytes_ += n;
}

void IoBuffer::append(std::string_view data) {
  while (!data.empty()) {
    std::size_t writable = 0;
    char* dst = reserveWritable(&writable);
    const std::size_t n = std::min(writable, data.size());
    std::memcpy(dst, data.data(), n);
    commitWrite(n);
    data.remove_prefix(n);
  }
}

std::size_t IoBuffer::readableBytes() const {
  return readable_bytes_;
}

void IoBuffer::consume(std::size_t n) {
  n = std::min(n, readable_bytes_);
  readable_bytes_ -= n;
  if (linearized_bytes_ > 0) {
    if (n >= linearized_bytes_) {
      resetLinearized();
    } else {
      linearized_offset_ += n;
      linearized_bytes_ -= n;
      if (linearized_offset_ >= 64 * 1024 &&
          linearized_offset_ >= linearized_.size() / 2) {
        linearized_.erase(0, linearized_offset_);
        linearized_offset_ = 0;
      }
    }
  }
  while (n > 0 && !blocks_.empty()) {
    BufferBlock* block = blocks_.front();
    const std::size_t take = std::min(n, block->size());
    block->consume(take);
    n -= take;
    if (block->size() == 0) {
      if (blocks_.size() == 1) {
        if (block->refcount() == 1) {
          block->reset();
          break;
        }
        if (block->writableBytes() >= 4096) {
          break;
        }
      }
      blocks_.pop_front();
      block->release();
    }
  }
}

std::string_view IoBuffer::readableView() {
  if (readable_bytes_ == 0) return {};
  if (blocks_.front()->size() == readable_bytes_) {
    if (linearized_bytes_ > 0) resetLinearized();
    return std::string_view(blocks_.front()->data() + blocks_.front()->begin(),
                            readable_bytes_);
  }
  if (linearized_bytes_ < readable_bytes_) {
    if (linearized_offset_ > 0 &&
        linearized_offset_ >= linearized_.size() / 2) {
      linearized_.erase(0, linearized_offset_);
      linearized_offset_ = 0;
    }
    if (linearized_.empty()) {
      linearized_.reserve(readable_bytes_);
    }
    std::size_t skip = linearized_bytes_;
    for (auto* block : blocks_) {
      const std::size_t sz = block->size();
      if (skip >= sz) {
        skip -= sz;
        continue;
      }
      linearized_.append(block->data() + block->begin() + skip, sz - skip);
      skip = 0;
    }
    linearized_bytes_ = readable_bytes_;
  }
  return std::string_view(linearized_).substr(linearized_offset_,
                                              linearized_bytes_);
}

BufferChain IoBuffer::slicePrefix(std::size_t n) {
  BufferChain chain;
  if (n == 0) return chain;
  std::size_t remaining = n;
  for (auto* block : blocks_) {
    const std::size_t take = std::min(remaining, block->size());
    chain.append(BufferSlice::retain(block, block->begin(), take));
    remaining -= take;
    if (remaining == 0) {
      break;
    }
  }
  consume(n);
  return chain;
}

BufferChain MakeBufferChain(BlockPool* pool, std::string_view bytes) {
  IoBuffer input(pool);
  input.append(bytes);
  return input.slicePrefix(bytes.size());
}

}  // namespace redis_proxy
