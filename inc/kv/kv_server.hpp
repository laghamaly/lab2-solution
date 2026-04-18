#pragma once

#include <cstdint>
#include <cstring>
#include <future>
#include <mutex>
#include <string>
#include <unordered_map>
#include <utility>

#include <grpcpp/grpcpp.h>

#include "common/common.hpp"
#include "kv.grpc.pb.h"
#include "rafty/raft.hpp"

namespace kv {

// op_type constants
static constexpr uint8_t OP_PUT    = 0;
static constexpr uint8_t OP_GET    = 1;
static constexpr uint8_t OP_APPEND = 2;

struct Op {
  uint8_t     type;
  uint64_t    client_id;
  uint64_t    seq_num;
  std::string key;
  std::string value;
};

inline std::string serialize(uint8_t type, uint64_t client_id, uint64_t seq_num,
                              const std::string &key, const std::string &value) {
  std::string out;
  out.reserve(1 + 8 + 8 + 4 + key.size() + 4 + value.size());

  out.push_back(static_cast<char>(type));

  auto write64 = [&](uint64_t v) {
    for (int i = 0; i < 8; ++i) out.push_back(static_cast<char>(v >> (8 * i)));
  };
  auto write32 = [&](uint32_t v) {
    for (int i = 0; i < 4; ++i) out.push_back(static_cast<char>(v >> (8 * i)));
  };

  write64(client_id);
  write64(seq_num);
  write32(static_cast<uint32_t>(key.size()));
  out.append(key);
  write32(static_cast<uint32_t>(value.size()));
  out.append(value);
  return out;
}

inline Op deserialize(const std::string &data) {
  Op op{};
  const uint8_t *p = reinterpret_cast<const uint8_t *>(data.data());

  auto read64 = [&]() -> uint64_t {
    uint64_t v = 0;
    for (int i = 0; i < 8; ++i) v |= (uint64_t(*p++) << (8 * i));
    return v;
  };
  auto read32 = [&]() -> uint32_t {
    uint32_t v = 0;
    for (int i = 0; i < 4; ++i) v |= (uint32_t(*p++) << (8 * i));
    return v;
  };

  op.type      = *p++;
  op.client_id = read64();
  op.seq_num   = read64();

  uint32_t klen = read32();
  op.key.assign(reinterpret_cast<const char *>(p), klen);
  p += klen;

  uint32_t vlen = read32();
  op.value.assign(reinterpret_cast<const char *>(p), vlen);
  return op;
}

class KvServer : public kvpb::KvService::Service {
public:
  explicit KvServer(rafty::Raft &raft) : raft_(raft) {
    store_.reserve(256);
    rifl_.reserve(64);
    pending_.reserve(16);
  }

  ~KvServer() {
    std::lock_guard<std::mutex> lk(mtx_);
    for (auto &[idx, op] : pending_)
      op.promise.set_value({false, ""});
    pending_.clear();
  }

  void on_apply(const rafty::ApplyResult &result) {
    if (!result.valid) return;

    Op op = deserialize(result.data);

    std::string ret_val;
    auto &entry = rifl_[op.client_id];
    if (op.seq_num != 0 && entry.seq_num >= op.seq_num) {
      ret_val = entry.value; // duplicate — return cached result
    } else {
      switch (op.type) {
        case OP_PUT: {
          store_[op.key] = op.value;
          ret_val = "";
          break;
        }
        case OP_GET: {
          auto it = store_.find(op.key);
          ret_val = (it != store_.end()) ? it->second : "";
          break;
        }
        case OP_APPEND: {
          store_[op.key] += op.value;
          ret_val = "";
          break;
        }
      }
      entry.seq_num = op.seq_num;
      entry.value   = ret_val;
    }

    std::lock_guard<std::mutex> lk(mtx_);
    auto it = pending_.find(result.index);
    if (it != pending_.end()) {
      bool match = (it->second.client_id == op.client_id &&
                    it->second.seq_num   == op.seq_num);
      it->second.promise.set_value({match, match ? ret_val : ""});
      pending_.erase(it);
    }
  }

  grpc::Status Put(grpc::ServerContext *context,
                   const kvpb::PutRequest *request,
                   kvpb::KvResponse *response) override {
    (void)context;
    auto pr = raft_.propose(
        serialize(OP_PUT, request->client_id(), request->seq_num(),
                  request->key(), request->value()));
    if (!pr.is_leader) {
      response->set_status(kvpb::KV_NOTLEADER);
      return grpc::Status::OK;
    }

    auto [ok, _] = wait_for_apply(pr.index, request->client_id(), request->seq_num());
    response->set_status(ok ? kvpb::KV_SUCCESS : kvpb::KV_TIMEOUT);
    return grpc::Status::OK;
  }

  grpc::Status Get(grpc::ServerContext *context,
                   const kvpb::GetRequest *request,
                   kvpb::GetResponse *response) override {
    (void)context;
    auto pr = raft_.propose(
        serialize(OP_GET, request->client_id(), request->seq_num(),
                  request->key(), ""));
    if (!pr.is_leader) {
      response->set_status(kvpb::KV_NOTLEADER);
      return grpc::Status::OK;
    }

    auto [ok, value] = wait_for_apply(pr.index, request->client_id(), request->seq_num());
    if (ok) {
      response->set_status(kvpb::KV_SUCCESS);
      response->set_value(value);
    } else {
      response->set_status(kvpb::KV_TIMEOUT);
    }
    return grpc::Status::OK;
  }

  grpc::Status Append(grpc::ServerContext *context,
                      const kvpb::AppendRequest *request,
                      kvpb::KvResponse *response) override {
    (void)context;
    auto pr = raft_.propose(
        serialize(OP_APPEND, request->client_id(), request->seq_num(),
                  request->key(), request->value()));
    if (!pr.is_leader) {
      response->set_status(kvpb::KV_NOTLEADER);
      return grpc::Status::OK;
    }

    auto [ok, _] = wait_for_apply(pr.index, request->client_id(), request->seq_num());
    response->set_status(ok ? kvpb::KV_SUCCESS : kvpb::KV_TIMEOUT);
    return grpc::Status::OK;
  }

private:
  std::pair<bool, std::string> wait_for_apply(uint64_t index,
                                               uint64_t client_id,
                                               uint64_t seq_num) {
    std::promise<std::pair<bool, std::string>> p;
    auto f = p.get_future();
    {
      std::lock_guard<std::mutex> lk(mtx_);
      pending_[index] = PendingOp{std::move(p), client_id, seq_num};
    }

    if (f.wait_for(std::chrono::seconds(2)) == std::future_status::timeout) {
      std::lock_guard<std::mutex> lk(mtx_);
      pending_.erase(index);
      return {false, ""};
    }
    return f.get();
  }

  rafty::Raft &raft_;

  std::unordered_map<std::string, std::string> store_;

  struct RiflEntry { uint64_t seq_num; std::string value; };
  std::unordered_map<uint64_t, RiflEntry> rifl_;

  struct PendingOp {
    std::promise<std::pair<bool, std::string>> promise;
    uint64_t client_id;
    uint64_t seq_num;
  };
  std::unordered_map<uint64_t, PendingOp> pending_;
  std::mutex mtx_;
};

} // namespace kv
