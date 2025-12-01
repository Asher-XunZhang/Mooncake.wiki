```c++
// conductor_proxy.h
#pragma once

#include <ylt/coro_http/coro_http_server.hpp>
#include <ylt/coro_http/coro_http_client.hpp>
#include <ylt/coro_io/client_pool.hpp>
#include <async_simple/coro/Lazy.h>

#include <boost/asio.hpp>
#include <nlohmann/json.hpp>

#include <unordered_map>
#include <vector>
#include <memory>
#include <atomic>
#include <shared_mutex>
#include <string>
#include <optional>


namespace mooncake_conductor {

constexpr std::string SSE_END_TOKEN = "data: [DONE]";

enum class NodeCapability : uint8_t {
    NONE = 0,
    PREFILL = 1 << 0,
    DECODING = 1 << 1,
    BOTH = PREFILL | DECODING
};

struct NodeInfo {
    std::string host;
    uint16_t port;
    NodeCapability capability;
    
    NodeInfo(std::string h, uint16_t p, NodeCapability cap)
        : host(std::move(h)), 
          port(p),
          capability(cap) {}

    void set_capability(NodeCapability cap) {
        capability = cap;
    }
    
    NodeCapability get_capability() const {
        return capability;
    }
    
    std::string get_node_key() const {
        return host + ":" + std::to_string(port);
    }
};

enum class RequestCategory {
    INFERENCE,
    OTHERS
};

struct RouteRule {
    std::string_view path_prefix;
    std::string_view method;
    RequestCategory category;
};

inline const std::vector<RouteRule> kRouteRules = {
    {"/v1/chat/completions", "POST", RequestCategory::INFERENCE},
    {"/v1/completions", "POST", RequestCategory::INFERENCE}
};

struct SchedulingDecision {
    std::shared_ptr<NodeInfo> prefill_node = nullptr;
    std::shared_ptr<NodeInfo> decode_node = nullptr;
    bool is_stream = false;
    std::string cache_key;
};

class ConductorProxy {
public:

    enum class PDTransferMode {
        SYNC,    // 同步：等待Prefill完成
        ASYNC    // 异步：Prefill/Decode并行执行
    };

    struct Config {
        size_t connect_retry_count = 3;
        uint16_t listen_port = 8080;
        uint32_t max_connections_per_host = 32;
        uint32_t connect_timeout_ms = 1000;
        uint32_t stream_connect_timeout_ms = 3000;
        bool enable_pd_separation = true;
        PDTransferMode pd_transfer_mode = PDTransferMode::SYNC;
    };

    ConductorProxy(const Config& config);
    ~ConductorProxy();

    bool start();
    void stop();
    void register_node(std::string host, uint16_t port, NodeCapability capability);

private:

    using HttpClient = coro_http::coro_http_client;
    using ClientPools = coro_io::client_pools<HttpClient>;
    using coro_http_request = coro_http::coro_http_request;
    using coro_http_response = coro_http::coro_http_response;
    
    /************* functions **************/

    std::string generate_request_id();
    
    RequestCategory classify_request(coro_http_request& req);
    
    async_simple::coro::Lazy<void> handle_request(coro_http_request& req, coro_http_response& resp);
    
    async_simple::coro::Lazy<void> direct_forward(
        coro_http_request& req, 
        coro_http_response& resp, 
        std::shared_ptr<NodeInfo> node);

    bool validate_request_method(coro_http_request& req, coro_http_response& resp);
    
    std::pair<std::string, std::unordered_map<std::string, std::string>> 
    prepare_forward_context(coro_http_request& req, const std::shared_ptr<NodeInfo>& node);
    
    async_simple::coro::Lazy<tl::expected<cinatra::resp_data, std::errc>> 
    handle_get_forward(std::string addr,
                       std::string endpoint,
                       std::unordered_map<std::string, std::string> headers);
    
    async_simple::coro::Lazy<tl::expected<cinatra::resp_data, std::errc>> 
    handle_non_stream_post_forward(std::string addr,
                                   std::string endpoint,
                                   std::string body,
                                   std::unordered_map<std::string, std::string> headers);
    
    async_simple::coro::Lazy<void> handle_stream_post_forward(coro_http_response& resp,
                                                            std::string addr,
                                                            std::string endpoint,
                                                            std::string body,
                                                            std::unordered_map<std::string, std::string> headers);
    
    std::unordered_map<std::string, std::string> build_forward_headers(const auto& original_headers);
    
    std::unordered_map<std::string, std::string> build_pd_separation_forward_headers(const std::string& request_id);

    void configure_sse_response(coro_http_response& resp);
    
    async_simple::coro::Lazy<void> forward_backend_response(coro_http_response& resp,
                                                            const tl::expected<cinatra::resp_data, std::errc>& result);
    
    void handle_forward_error(coro_http_response& resp, const std::string& error_msg, int error_code);

    SchedulingDecision make_scheduling_decision(coro_http_request& req, coro_http_response& resp);
    
    bool is_stream_req(coro_http_request& req);
    
    void update_client_pools(std::shared_ptr<NodeInfo> new_node_ptr, NodeCapability prev_cap);
    void update_node_categories(std::shared_ptr<NodeInfo> new_node_ptr, NodeCapability prev_cap);

    /************** pd 分离相关 *******************/
    std::shared_ptr<NodeInfo> select_mixed_node();
    std::shared_ptr<NodeInfo> select_prefill_node();
    std::shared_ptr<NodeInfo> select_decode_node();
    
    std::string generate_pd_request_id(const std::string& prefill_addr, 
                                       const std::string& decode_addr);
    
    async_simple::coro::Lazy<void> handle_pd_separation(
                        coro_http_request& req, 
                        coro_http_response& resp);


    async_simple::coro::Lazy<void> handle_sync_pd_transfer(coro_http_request& req,
                                                        coro_http_response& resp,
                                                        std::shared_ptr<NodeInfo> prefill_node,
                                                        std::shared_ptr<NodeInfo> decode_node);

    async_simple::coro::Lazy<tl::expected<cinatra::resp_data, std::errc>> send_prefill_request(
                                                        std::shared_ptr<NodeInfo> prefill_node,
                                                        coro_http_request& original_req,
                                                        const std::unordered_map<std::string, std::string>& headers);

    async_simple::coro::Lazy<void> send_decode_request(coro_http_request& req,
                                                       coro_http_response& resp,
                                                       std::shared_ptr<NodeInfo> decode_node,
                                                       const std::unordered_map<std::string, std::string>& headers,
                                                       const std::optional<nlohmann::json>& kv_params_opt);

    std::unordered_map<std::string, std::string> generate_pd_separation_forward_headers(const std::string& request_id);
    std::string generate_prefill_request_body(coro_http_request& original_req);
    std::string generate_decode_request_body(coro_http_request& original_req,
                                             const std::optional<nlohmann::json>& prefill_kv_params);
    std::optional<nlohmann::json> extract_kv_transfer_params(const std::string_view prefill_response_body);


    /********* fields **********/
    Config config_;

    coro_io::client_pool<HttpClient>::pool_config non_stream_pool_cfg_;
    coro_io::client_pool<HttpClient>::pool_config stream_pool_cfg_;
    
    std::vector<std::shared_ptr<NodeInfo>> registered_nodes_;
    std::vector<std::shared_ptr<NodeInfo>> prefill_capable_nodes_;
    std::vector<std::shared_ptr<NodeInfo>> decoding_capable_nodes_;
    std::vector<std::shared_ptr<NodeInfo>> mixed_capable_nodes_;
    
    std::shared_ptr<ClientPools> non_stream_client_pools_;
    std::shared_ptr<ClientPools> stream_client_pools_;
    
    coro_http::coro_http_server http_server_;
    std::shared_mutex pools_mutex_;
    std::shared_mutex nodes_mutex_;
    std::atomic<bool> running_{false};
    std::string api_key_header_;
};

} // namespace mooncake_conductor
```

```c++
// conductor_types.h
#pragma once

#include <string>
#include <vector>
#include <unordered_map>
#include <cstdint>

namespace mooncake_conductor {

struct SLORequirement {
    double max_ttft_ms = 100.0;
    double max_tbt_ms = 50.0;
    int priority = 1;
};


struct NodeMetrics {
    double gpu_utilization = 0.0;
    uint32_t queue_depth = 0;
    uint64_t memory_used_bytes = 0;
    uint64_t memory_total_bytes = 0;
    double kv_cache_hit_rate = 0.0;
    int64_t last_update_time = 0;
};

struct ProxyServerArgs {
    int port;
    std::string host;
    int mooncake_store_port;
    std::string mooncake_store_host;
    std::vector<std::string> prefiller_hosts;
    std::vector<int> prefiller_ports;
    std::vector<std::string> decoder_hosts;
    std::vector<int> decoder_ports;
    std::vector<std::string> mixed_hosts;
    std::vector<int> mixed_ports;
    int max_retries;
    double retry_delay;
    bool enable_pd_separation;
    std::vector<std::pair<std::string, int>> prefiller_instances;
    std::vector<std::pair<std::string, int>> decoder_instances;
    std::vector<std::pair<std::string, int>> mixed_instances;
};


struct CacheMatchRequest {
    std::string request_id;
    std::vector<int> prompt_tokens;
    std::string model_name;
    SLORequirement slo_requirements;

    CacheMatchRequest(std::vector<int> tokens, std::string model, 
                     SLORequirement slo = {}, std::string rid = "")
        : prompt_tokens(std::move(tokens)), model_name(std::move(model)),
          slo_requirements(std::move(slo)), request_id(std::move(rid)) {
        if (request_id.empty()) {
            request_id = generate_uuid();
        }
    }
    
private:
    static std::string generate_uuid();
};

// ============ HTTP请求结构 ============
struct HttpRequest {
    std::string url;
    std::string method{"POST"};  // 默认为POST
    std::unordered_map<std::string, std::string> headers;
    std::string body;

    [[nodiscard]] bool isValid() const { return !url.empty() && !method.empty(); }

    [[nodiscard]] std::string toString() const {
        return "HttpRequest{url: " + url + ", method: " + method +
                ", body_size: " + std::to_string(body.size()) + "}";
    }
};

// ============ Tokenization相关 ============
struct TokenizationResult {
    std::vector<int> token_ids;
    std::string model_name;
    size_t token_count{0};
    bool truncated{false};
    std::string error_message;

    [[nodiscard]] bool isValid() const {
        return error_message.empty() && !token_ids.empty();
    }

    [[nodiscard]] std::string toString() const {
        return "TokenizationResult{tokens: " + std::to_string(token_count) +
                ", model: " + model_name + ", error: " + error_message + "}";
    }
};

// ============ 引擎配置 ============
struct EngineConfig {
    std::string model_name;
    int tensor_parallel_size{1};
    int pipeline_parallel_size{1};
    int max_sequence_length{4096};
    std::string dtype{"float16"};
    int block_size{128};

    [[nodiscard]] bool isValid() const { return !model_name.empty(); }

    [[nodiscard]] std::string toString() const {
        return "EngineConfig{model: " + model_name +
                ", tp_size: " + std::to_string(tensor_parallel_size) + "}";
    }
};

// ============ 负载指标 ============
struct LoadMetrics {
    double gpu_utilization{0.0};
    double cpu_utilization{0.0};
    uint64_t memory_used{0};
    uint64_t memory_total{0};
    uint32_t queue_depth{0};
    uint32_t active_requests{0};
    double tokens_per_second{0.0};
    double kv_cache_utilization{0.0};
    bool is_healthy{false};

    [[nodiscard]] double getLoadFactor() const {
        return (gpu_utilization * 0.6 + cpu_utilization * 0.2 +
                static_cast<double>(queue_depth) / 100.0 * 0.2);
    }

    [[nodiscard]] std::string toString() const {
        return "LoadMetrics{gpu: " + std::to_string(gpu_utilization * 100) +
                "%, queue: " + std::to_string(queue_depth) + "}";
    }
};

}
```

```c++
// conductor_utils.h
#pragma once

#include <string>
#include <cstdint>
#include <chrono>
#include <string_view>
#include <source_location>

namespace mooncake_conductor {

bool safe_env_to_positive_int(const char*, int&);
std::string uuid_to_str(const std::pair<uint64_t, uint64_t>&);

class Timer {
private:
    std::chrono::steady_clock::time_point start_time;
    std::string message;
    std::source_location location;
public:
    explicit Timer(std::string_view msg = "", 
                  std::source_location loc = std::source_location::current());
    
    Timer(const Timer&) = delete;
    Timer& operator=(const Timer&) = delete;
    Timer(Timer&&) = delete;
    Timer& operator=(Timer&&) = delete;
    
    ~Timer();
    
    [[nodiscard]] auto elapsed() const -> int64_t;
    void reset();
    static auto create(std::string_view msg) -> Timer;
};
}
```

```c++
// cli_parse.cpp
#include "conductor_types.h"

#include <gflags/gflags.h>
#include <glog/logging.h>

#include <vector>
#include <string>
#include <sstream>
#include <stdexcept>
#include <string_view>
#include <charconv>


DEFINE_int32(port, 8000, "Port number");
DEFINE_string(host, "localhost", "Host address");
DEFINE_int32(mooncake_store_port, 50051, "Mooncake Store Port number");
DEFINE_string(mooncake_store_host, "localhost", "Mooncake Store Host address");
DEFINE_string(prefiller_hosts, "", "Comma-separated list of prefiller hosts");
DEFINE_string(prefiller_ports, "", "Comma-separated list of prefiller ports");
DEFINE_string(decoder_hosts, "", "Comma-separated list of decoder hosts");
DEFINE_string(decoder_ports, "", "Comma-separated list of decoder ports");
DEFINE_string(mixed_hosts, "", "Comma-separated list of mixed hosts");
DEFINE_string(mixed_ports, "", "Comma-separated list of mixed ports");
DEFINE_string(pd_enable, "", "PD model");
DEFINE_int32(max_retries, 3, "Maximum number of retries for HTTP requests");
DEFINE_double(retry_delay, 0.001, "Base delay (seconds) for exponential backoff retries");

namespace {

std::vector<std::string> split_str_list(const std::string& str, char delimiter) {
    std::vector<std::string> result;
    
    // 处理空字符串输入
    if (str.empty()) {
        return result; // 返回空向量
    }
    
    std::istringstream ss(str);
    std::string token;
    
    // 使用getline分割字符串，保留空字段
    while (std::getline(ss, token, delimiter)) {
        result.push_back(token);
    }
    
    // 特殊情况：如果字符串以分隔符结尾，需要添加一个空字符串
    if (!str.empty() && str.back() == delimiter) {
        result.push_back("");
    }
    
    return result;
}


std::vector<int> parse_int_list(const std::string& str, char delimiter) {
    std::vector<int> result;
    
    // 处理空字符串输入
    if (str.empty()) {
        return result; // 返回空向量
    }
    
    std::istringstream ss(str);
    std::string token;
    
    while (std::getline(ss, token, delimiter)) {
        // 跳过空token（连续分隔符情况）
        if (token.empty()) {
            continue;
        }
        
        // 使用C++17的from_chars进行高效转换（推荐方式）
        int value;
        auto [ptr, ec] = std::from_chars(token.data(), token.data() + token.size(), value);
        
        if (ec == std::errc()) {
            result.push_back(value);
        } else {
            // 转换失败，抛出异常或处理错误
            throw std::invalid_argument("无法将 '" + token + "' 转换为整数");
        }
    }
    
    return result;
}

}

namespace mooncake_conductor {

ProxyServerArgs parse_args(int argc, char** argv) {
    gflags::ParseCommandLineFlags(&argc, &argv, true);
    
    ProxyServerArgs args;
    args.port = FLAGS_port;
    args.host = FLAGS_host;
    args.mooncake_store_port = FLAGS_mooncake_store_port;
    args.mooncake_store_host = FLAGS_mooncake_store_host;
    args.max_retries = FLAGS_max_retries;
    args.retry_delay = FLAGS_retry_delay;
    
    args.prefiller_hosts = split_str_list(FLAGS_prefiller_hosts, ',');
    args.prefiller_ports = parse_int_list(FLAGS_prefiller_ports, ',');
    args.decoder_hosts = split_str_list(FLAGS_decoder_hosts, ',');
    args.decoder_ports = parse_int_list(FLAGS_decoder_ports, ',');
    args.mixed_hosts = split_str_list(FLAGS_mixed_hosts, ',');
    args.mixed_ports = parse_int_list(FLAGS_mixed_ports, ',');

    // validate host and port number match
    if (args.prefiller_hosts.size() != args.prefiller_ports.size()) {
        throw std::invalid_argument(
            "Number of prefiller hosts must match number of prefiller ports");
    }
    
    if (args.decoder_hosts.size() != args.decoder_ports.size()) {
        throw std::invalid_argument(
            "Number of decoder hosts must match number of decoder ports");
    }

    if (args.mixed_hosts.size() != args.mixed_ports.size()) {
        throw std::invalid_argument(
            "Number of mixed hosts must match number of mixed ports");
    }
    
    for (size_t i = 0; i < args.prefiller_hosts.size(); ++i) {
        args.prefiller_instances.emplace_back(args.prefiller_hosts[i], args.prefiller_ports[i]);
    }
    
    for (size_t i = 0; i < args.decoder_hosts.size(); ++i) {
        args.decoder_instances.emplace_back(args.decoder_hosts[i], args.decoder_ports[i]);
    }

    for (size_t i = 0; i < args.mixed_hosts.size(); ++i) {
        args.mixed_instances.emplace_back(args.mixed_hosts[i], args.mixed_ports[i]);
    }

    args.enable_pd_separation = FLAGS_pd_enable == "true" ? true : false;
    args.enable_pd_separation = args.enable_pd_separation || 
                                (!args.prefiller_instances.empty() && !args.decoder_instances.empty());

    LOG(INFO) << "Conductor server port: " << args.port << ", host: " << args.host
              << ", prefiller hosts: " << FLAGS_prefiller_hosts
              << ", prefiller ports: " << FLAGS_prefiller_ports
              << ", decoder hosts: " << FLAGS_decoder_hosts
              << ", decoder ports: " << FLAGS_decoder_ports
              << ", both hosts: " << FLAGS_mixed_hosts
              << ", both ports: " << FLAGS_mixed_ports
              << ", PD enable: " << (args.enable_pd_separation ? "true" : "false");
    
    return args;
}

}
```

```c++
//  conductor_proxy.cpp
#include "conductor_proxy.h"
#include "conductor_utils.h"
#include "types.h"

#include <glog/logging.h>

#include <algorithm>
#include <chrono>
#include <random>
#include <thread>
#include <ranges>
#include <future>


namespace mooncake_conductor {

static std::function<async_simple::coro::Lazy<void>(std::string_view)> 
create_inline_chunk_handler(
    std::shared_ptr<decltype(std::declval<coro_http::coro_http_response>().get_conn())> conn_ptr)
{
    struct ChunkState {
        bool has_begin = false;
    };
    
    auto state = std::make_shared<ChunkState>();
    
    return [conn_ptr, state](std::string_view data) mutable -> async_simple::coro::Lazy<void> {
        if (!state->has_begin) {
            state->has_begin = co_await (*conn_ptr)->begin_chunked();
        }
        co_await (*conn_ptr)->write_chunked(data);

        if (data.starts_with(SSE_END_TOKEN)) {
            co_await (*conn_ptr)->end_chunked();
        }
    };
}

ConductorProxy::ConductorProxy(const Config& config)
    : config_(config),
      http_server_(std::thread::hardware_concurrency(), config.listen_port),
      api_key_header_([] {
          if (char* key = std::getenv("OPENAI_API_KEY")) {
              return std::string("Bearer ") + std::string(key);
          }
          return std::string("Bearer "); // 空key
      }())
{
    using namespace coro_http;


    non_stream_pool_cfg_.max_connection = config_.max_connections_per_host;
    non_stream_pool_cfg_.idle_timeout = std::chrono::milliseconds(config_.connect_timeout_ms);
    non_stream_pool_cfg_.connect_retry_count = config_.connect_retry_count;

    stream_pool_cfg_.max_connection = config_.max_connections_per_host / 2;
    stream_pool_cfg_.idle_timeout = std::chrono::milliseconds(config_.stream_connect_timeout_ms);
    stream_pool_cfg_.connect_retry_count = config_.connect_retry_count;

    non_stream_client_pools_ = std::make_shared<ClientPools>(non_stream_pool_cfg_);
    stream_client_pools_ = std::make_shared<ClientPools>(stream_pool_cfg_);

    prefill_capable_nodes_.clear();
    decoding_capable_nodes_.clear();
    mixed_capable_nodes_.clear();

    http_server_.set_http_handler<GET, POST>(
        R"(/(.*))",
        [this](coro_http_request& req, coro_http_response& resp) 
            -> async_simple::coro::Lazy<void> {
            static std::atomic<uint64_t> request_count{0};
            Timer timer{ "Request " + std::to_string(++request_count) + " "};
            co_await handle_request(req, resp); // 全链路协程入口
        }
    );
}


ConductorProxy::~ConductorProxy() {
    if (running_) {
        this->stop();
    }
}

std::string ConductorProxy::generate_request_id() {
    return mooncake_conductor::uuid_to_str(mooncake::generate_uuid());
}

void ConductorProxy::register_node(std::string host, uint16_t port, NodeCapability capability) {
    
    {
        std::lock_guard<std::shared_mutex> lock(nodes_mutex_);
        
        NodeCapability prev_cap = NodeCapability::NONE;
        std::shared_ptr<NodeInfo> new_node_ptr = nullptr;

        auto existing = std::ranges::find_if(registered_nodes_, 
            [&](const auto& node) { return node->host == host && node->port == port; });
        if (existing != registered_nodes_.end()) {
            prev_cap = (*existing)->get_capability();
            (*existing)->set_capability(capability);
            new_node_ptr = *existing;
        } else {
            new_node_ptr = std::make_shared<NodeInfo>(std::move(host), port, capability);
            registered_nodes_.push_back(new_node_ptr);
        }
        update_node_categories(new_node_ptr, prev_cap);
        update_client_pools(new_node_ptr, prev_cap);
    }

    LOG(INFO) << "mixed_capable_nodes_ " << mixed_capable_nodes_.size() << " nodes";
    LOG(INFO) << "prefill_capable_nodes_ " << prefill_capable_nodes_.size() << " nodes";
    LOG(INFO) << "decoding_capable_nodes_ " << decoding_capable_nodes_.size() << " nodes";
    LOG(INFO)  << "Node " << host << ":" << port << "has been registed";
}


void ConductorProxy::update_client_pools(std::shared_ptr<NodeInfo> new_node_ptr, NodeCapability prev_cap) {
    std::lock_guard<std::shared_mutex> lock(pools_mutex_);
    
    auto node_key = new_node_ptr->get_node_key();
    NodeCapability curr_cap = new_node_ptr->get_capability();
    
    if (prev_cap == curr_cap) {
        return;
    }
    
    // 分析之前和当前的能力需求
    bool prev_needs_stream = (prev_cap == NodeCapability::DECODING) || 
                            (prev_cap == NodeCapability::BOTH) ||
                            ((!config_.enable_pd_separation) && prev_cap == NodeCapability::BOTH);
    
    bool curr_needs_stream = (curr_cap == NodeCapability::DECODING) || 
                            (curr_cap == NodeCapability::BOTH) ||
                            ((!config_.enable_pd_separation) && curr_cap == NodeCapability::BOTH);
    
    // 非流式连接池：所有节点都需要，始终更新
    auto non_stream_pool = non_stream_client_pools_->at(node_key, non_stream_pool_cfg_);
    if (!non_stream_pool) {
        LOG(ERROR) << "Failed to update non-stream client pool for node: " << node_key;
    } else {
        LOG(INFO) << "Updated non-stream pool for " << node_key;
    }
    
    // 流式连接池：增量更新逻辑
    if (prev_needs_stream && !curr_needs_stream) {
        // 之前需要流式池，现在不需要：由于client_pools没有erase，我们无法移除
        // 连接池会保持但不再使用，依赖超时机制自动清理
        LOG(INFO) << "Node " << node_key << " no longer needs stream pool, keeping for timeout cleanup";
    } else if (!prev_needs_stream && curr_needs_stream) {
        // 之前不需要，现在需要：创建
        auto stream_pool = stream_client_pools_->at(node_key, stream_pool_cfg_);
        if (!stream_pool) {
            LOG(ERROR) << "Failed to create stream client pool for node: " << node_key;
        } else {
            LOG(INFO) << "Created stream pool for " << node_key << " (capability changed)";
        }
    } else if (curr_needs_stream) {
        // 持续需要流式池：更新配置
        auto stream_pool = stream_client_pools_->at(node_key, stream_pool_cfg_);
        if (!stream_pool) {
            LOG(ERROR) << "Failed to update stream client pool for node: " << node_key;
        } else {
            LOG(INFO) << "Refreshed stream pool for " << node_key;
        }
    }
}

void ConductorProxy::update_node_categories(std::shared_ptr<NodeInfo> new_node_ptr, NodeCapability prev_cap) {
    // 注意：调用此函数前必须已持有 nodes_mutex_ 锁
    
    NodeCapability curr_cap = new_node_ptr->get_capability();
    if (prev_cap == curr_cap) return;

    auto remove_node = [&](auto& vec) {
        vec.erase(std::remove(vec.begin(), vec.end(), new_node_ptr), vec.end());
    };

    static const std::unordered_map<NodeCapability, std::vector<std::shared_ptr<NodeInfo>>*> cap_map = {
        {NodeCapability::PREFILL, &prefill_capable_nodes_},
        {NodeCapability::DECODING, &decoding_capable_nodes_},
        {NodeCapability::BOTH, &mixed_capable_nodes_}
    };

    if (prev_cap != NodeCapability::NONE) {
        if (auto it = cap_map.find(prev_cap); it != cap_map.end()) {
            remove_node(*(it->second));
        }
    }
    
    if (auto it = cap_map.find(curr_cap); it != cap_map.end()) {
        auto& vec = *(it->second);
        if (std::find(vec.begin(), vec.end(), new_node_ptr) == vec.end()) {
            vec.push_back(new_node_ptr);
        }
    }
}

bool ConductorProxy::start() {
    if (running_.exchange(true)) return false;
    
    if (registered_nodes_.empty()) {
        LOG(ERROR) << "Warning: No nodes registered.";
    }
    
    try {
        http_server_.async_start();
        LOG(INFO) << "Mooncake Conductor started on port " << config_.listen_port
                  << " with " << registered_nodes_.size() << " nodes";
        LOG(INFO) << " mixed capable nodes: " << mixed_capable_nodes_.size() << " nodes";
        LOG(INFO) << " prefill capable nodes: " << prefill_capable_nodes_.size() << " nodes";
        LOG(INFO) << " decoding capable nodes: " << decoding_capable_nodes_.size() << " nodes";
        return true;
    } catch (const std::exception& e) {
        LOG(ERROR) << "HTTP server start failed: " << e.what();
        running_.store(false);
        return false;
    }
}

void ConductorProxy::stop() {
    if (!running_.exchange(false)) return;
    http_server_.stop();
    LOG(INFO) << "Mooncake Conductor stopped";
}


bool ConductorProxy::is_stream_req(coro_http::coro_http_request& req) {
    return nlohmann::json::parse(req.get_body()).value("stream", false);
}

RequestCategory ConductorProxy::classify_request(coro_http::coro_http_request& req) {
    std::string_view path = req.get_url();
    std::string_view method = req.get_method();

    for (const auto& rule : kRouteRules) {
        if (method == rule.method && path.starts_with(rule.path_prefix)) {
            return rule.category;
        }
    }
    return RequestCategory::OTHERS;
}

async_simple::coro::Lazy<void> ConductorProxy::handle_request(coro_http::coro_http_request& req, coro_http::coro_http_response& resp) {
    if (!running_.load(std::memory_order_acquire)) {
        resp.set_status_and_content(cinatra::status_type::service_unavailable, 
                                   "Service unavailable");
        co_return;
    }

    auto category = classify_request(req);
    
    if (category == RequestCategory::INFERENCE) {
        if (config_.enable_pd_separation) {
            co_await handle_pd_separation(req, resp);
            co_return;
        } else {
            auto target_node = select_mixed_node();
            if (!target_node) {
                resp.set_status_and_content(cinatra::status_type::internal_server_error, 
                                        "Failed to select target node:"
                                        " no nodes available");
                co_return;
            }

            co_await direct_forward(req, resp, target_node);
        }
    } else {
        // 拒绝通过其它端点访问Conductor
        resp.set_status_and_content(cinatra::status_type::method_not_allowed, 
                                   "Non-inference endpoints are currently "
                                   "not supported for accessing Mooncake Conductor");
    }
}

std::shared_ptr<NodeInfo> ConductorProxy::select_mixed_node() {
    std::lock_guard<std::shared_mutex> lock(nodes_mutex_);
    if (mixed_capable_nodes_.empty()) {
        LOG(ERROR) << "No mixed-capable nodes available";
        return nullptr;
    }
    // TODO: 后需通过计算策略选择最佳混合节点
    static size_t index = 0;
    auto node = mixed_capable_nodes_[index % mixed_capable_nodes_.size()];
    index++;
    return node;
}

/******************************************  PD分离相关：Begin ******************************************************/

std::shared_ptr<NodeInfo> ConductorProxy::select_prefill_node() {
    std::lock_guard<std::shared_mutex> lock(nodes_mutex_);
    if (prefill_capable_nodes_.empty()) {
        LOG(ERROR) << "No prefill-capable nodes available";
        return nullptr;
    }
    // TODO: 后需通过计算策略选择最佳P节点
    static size_t index = 0;
    auto node = prefill_capable_nodes_[index % prefill_capable_nodes_.size()];
    index++;
    return node;
}

std::shared_ptr<NodeInfo> ConductorProxy::select_decode_node() {
    std::lock_guard<std::shared_mutex> lock(nodes_mutex_);
    if (decoding_capable_nodes_.empty()) {
        LOG(ERROR) << "No decode-capable nodes available";
        return nullptr;
    }
    // TODO: 后需通过计算策略选择最佳D节点
    static size_t index = 0;
    auto node = decoding_capable_nodes_[index % decoding_capable_nodes_.size()];
    index++;
    return node;
}


std::string ConductorProxy::generate_pd_request_id(const std::string& prefill_addr, 
                                                 const std::string& decode_addr) {
    return prefill_addr + "___" + decode_addr + "___" + generate_request_id();
}

async_simple::coro::Lazy<void> ConductorProxy::handle_pd_separation(
    coro_http::coro_http_request& req, 
    coro_http::coro_http_response& resp) {
    
    LOG(INFO) << "Processing request in PD-separation mode, transfer_mode: " 
              << (config_.pd_transfer_mode == PDTransferMode::SYNC ? "SYNC" : "ASYNC");
    
    // 1. 选择Prefill和Decode节点
    auto prefill_node = select_prefill_node();
    auto decode_node = select_decode_node();
    
    if (!prefill_node || !decode_node) {
        resp.set_status_and_content(
            cinatra::status_type::internal_server_error,
            "No available prefill or decode nodes"
        );
        co_return;
    }
    
    // 2. 根据传输模式选择处理逻辑
    if (config_.pd_transfer_mode == PDTransferMode::SYNC) {
        co_await handle_sync_pd_transfer(req, resp, prefill_node, decode_node);
    } else {
        // co_await handle_async_pd_transfer(req, resp, prefill_node, decode_node);
        LOG(WARNING) << "Async PD transfer mode not implemented, using sync fallback...";
        co_await handle_sync_pd_transfer(req, resp, prefill_node, decode_node);
    }
}

async_simple::coro::Lazy<void> ConductorProxy::handle_sync_pd_transfer(
    coro_http::coro_http_request& req,
    coro_http::coro_http_response& resp,
    std::shared_ptr<NodeInfo> prefill_node,
    std::shared_ptr<NodeInfo> decode_node) {

    try {

        std::string request_id = generate_pd_request_id(
            prefill_node->get_node_key(), 
            decode_node->get_node_key()
        );

        auto headers = generate_pd_separation_forward_headers(request_id);

        // 2. 使用现有的send_request接口转发到Prefill节点
        auto prefill_result = co_await send_prefill_request(prefill_node, req, headers);
        
        if (!prefill_result.has_value()) {
            LOG(ERROR) << "Prefill request failed";
            resp.set_status_and_content(
                cinatra::status_type::bad_gateway,
                "Prefill processing failed"
            );
            co_return;
        }
        
        // 3. 验证Prefill响应
        const auto& prefill_data = prefill_result.value();
        auto prefill_resp_status = static_cast<coro_http::status_type>(prefill_data.status);
        if (prefill_resp_status != cinatra::status_type::ok) {
            LOG(ERROR) << "Prefill response status: " 
                       << cinatra::to_http_status_string(prefill_resp_status);
            resp.set_status_and_content(
                prefill_resp_status,
                std::string(prefill_data.resp_body)
            );
            co_return;
        }
        // 5. 提取KV传输参数（如果存在）
        auto kv_transfer_params = extract_kv_transfer_params(prefill_data.resp_body);
        // 6. 准备并发送Decode请求
        co_await send_decode_request(req, resp, decode_node, headers, kv_transfer_params);

    } catch (const std::exception& e) {
        LOG(ERROR) << "Exception in sync PD transfer: " << e.what();
        resp.set_status_and_content(
            cinatra::status_type::internal_server_error,
            "Internal PD transfer error"
        );
    }
}


async_simple::coro::Lazy<tl::expected<cinatra::resp_data, std::errc>> 
ConductorProxy::send_prefill_request(
    std::shared_ptr<NodeInfo> prefill_node,
    coro_http::coro_http_request& original_req,
    const std::unordered_map<std::string, std::string>& headers) {
    try {
        // 构建目标URL和请求体
        auto addr = std::string(prefill_node->get_node_key());
        auto endpoint = std::string(original_req.get_url());
        auto prefill_req_body = generate_prefill_request_body(original_req);

        // 使用现有的非流式连接池接口发送请求
        co_return co_await handle_non_stream_post_forward(std::move(addr), std::move(endpoint),
                                                          std::move(prefill_req_body), headers);
        
    } catch (const std::exception& e) {
        LOG(ERROR) << "Exception in send_prefill_request: " << e.what();
        co_return tl::make_unexpected(std::errc::io_error);
    }
}


async_simple::coro::Lazy<void> ConductorProxy::send_decode_request(
    coro_http::coro_http_request& req,
    coro_http::coro_http_response& resp,
    std::shared_ptr<NodeInfo> decode_node,
    const std::unordered_map<std::string, std::string>& headers,
    const std::optional<nlohmann::json>& kv_params_opt) {
    
    try {
        // 生成Decode请求体
        std::string decode_body = generate_decode_request_body(req, kv_params_opt);
        auto addr = std::string(decode_node->get_node_key());
        auto endpoint = std::string(req.get_url());

        if (is_stream_req(req)) {
            co_await handle_stream_post_forward(resp, std::move(addr), std::move(endpoint), std::move(decode_body), headers);
        } else {
            auto result = co_await handle_non_stream_post_forward(std::move(addr), std::move(endpoint), std::move(decode_body), headers);
            co_await forward_backend_response(resp, result);
        }
    } catch (const std::exception& e) {
        LOG(ERROR) << "Exception in execute_decode_stage: " << e.what();
        resp.set_status_and_content(
            cinatra::status_type::internal_server_error,
            "Decode stage error"
        );
    }
}

std::unordered_map<std::string, std::string> 
ConductorProxy::generate_pd_separation_forward_headers(const std::string& request_id) {
    std::unordered_map<std::string, std::string> headers;
    headers["Authorization"] = api_key_header_;
    headers["X-Request-Id"] = request_id;
    headers["Connection"] = "keep-alive";
    return headers;
}

std::string ConductorProxy::generate_prefill_request_body(coro_http::coro_http_request& original_req) {
    try {
        nlohmann::json req_json = nlohmann::json::parse(original_req.get_body());

        req_json["max_tokens"] = 1;
        req_json["min_tokens"] = 1;
        req_json["stream"] = false;
        
        if (req_json.contains("stream_options")) {
            req_json.erase("stream_options");
        }

        req_json["kv_transfer_params"] = {
            {"do_remote_decode", true},
            {"do_remote_prefill", false}
        };
        
        return req_json.dump();
    } catch (const std::exception& e) {
        return std::string(original_req.get_body());
    }
}

std::string ConductorProxy::generate_decode_request_body(
    coro_http::coro_http_request& original_req,
    const std::optional<nlohmann::json>& prefill_kv_params = std::nullopt) 
{
    try {
        nlohmann::json req_json = nlohmann::json::parse(original_req.get_body());
        if (prefill_kv_params) {
            req_json["kv_transfer_params"] = *prefill_kv_params;
        }
        return req_json.dump();
    } catch (const std::exception& e) {
        return std::string(original_req.get_body());
    }
}


std::optional<nlohmann::json> ConductorProxy::extract_kv_transfer_params(
    const std::string_view response_body) {
    
    try {
        if (response_body.empty()) {
            LOG(WARNING) << "Empty prefill response body";
            return std::nullopt;
        }

        nlohmann::json response_json;
        try {
            response_json = nlohmann::json::parse(response_body);
        } catch (const nlohmann::json::parse_error& e) {
            LOG(ERROR) << "Failed to parse prefill response JSON: " << e.what();
            return std::nullopt;
        }
        
        if (response_json.contains("kv_transfer_params")) {
            auto kv_params = response_json["kv_transfer_params"];
            if (!kv_params.is_object()) {
                LOG(WARNING) << "kv_transfer_params exists but is not a valid object: " 
                             << kv_params.type_name();
                return std::nullopt;
            }
            return kv_params;
        } else {
            LOG(WARNING) << "No kv_transfer_params found in prefill response";
            return std::nullopt;
        }
        
    } catch (const std::exception& e) {
        LOG(ERROR) << "Exception while extracting KV transfer params: " << e.what();
        return std::nullopt;
    }
}

/******************************************  PD分离相关：END ******************************************************/


async_simple::coro::Lazy<void> ConductorProxy::direct_forward(
    coro_http::coro_http_request& req,
    coro_http::coro_http_response& resp,
    std::shared_ptr<NodeInfo> node) 
{
    // 1. 快速校验前置条件
    if (!validate_request_method(req, resp)) {
        co_return;
    }
    // 2. 准备转发基础数据
    const auto headers = build_forward_headers(req.get_headers());
    auto addr = std::string(node->get_node_key());
    auto endpoint = std::string(req.get_url());
    auto body = std::string(req.get_body());

    try {
        // 3. 分发到具体处理逻辑
        if (req.get_method() == "GET") {
            auto result = co_await handle_get_forward(std::move(addr), std::move(endpoint), std::move(headers));
            co_await forward_backend_response(resp, result);
        } 
        else if (req.get_method() == "POST") {
            if (is_stream_req(req)) {
                co_await handle_stream_post_forward(resp, std::move(addr), std::move(endpoint), std::move(body), std::move(headers));
            } else {
                auto result = co_await handle_non_stream_post_forward(std::move(addr), std::move(endpoint), std::move(body), std::move(headers));
                co_await forward_backend_response(resp, result);
            }
        }
    } catch (const std::exception& e) {
        LOG(ERROR) << "Forwarding exception: " << e.what();
        resp.set_status_and_content(
            coro_http::status_type::internal_server_error,
            "Internal forwarding error"
        );
    }
}

bool ConductorProxy::validate_request_method(
    coro_http::coro_http_request& req,
    coro_http::coro_http_response& resp) 
{
    const auto& method = req.get_method();
    if (method != "GET" && method != "POST") {
        resp.set_status_and_content(
            coro_http::status_type::method_not_allowed,
            "Method not supported by conductor"
        );
        return false;
    }
    return true;
}

async_simple::coro::Lazy<tl::expected<cinatra::resp_data, std::errc>>
ConductorProxy::handle_get_forward(
    std::string addr,
    std::string endpoint,
    std::unordered_map<std::string, std::string> headers) 
{
    co_return co_await non_stream_client_pools_->send_request(
        std::string(addr),
        [addr = std::move(addr), endpoint = std::move(endpoint), headers = std::move(headers)]
        (coro_http::coro_http_client& client) -> async_simple::coro::Lazy<cinatra::resp_data> {
            auto uri = "http://" + std::move(addr) + std::move(endpoint);
            co_return co_await client.async_get(std::move(uri), std::move(headers));
        }
    );
}

async_simple::coro::Lazy<tl::expected<cinatra::resp_data, std::errc>>
ConductorProxy::handle_non_stream_post_forward(
    std::string addr,
    std::string endpoint,
    std::string body,
    std::unordered_map<std::string, std::string> headers)
{
    co_return co_await non_stream_client_pools_->send_request(
        std::string(addr),
        [addr = std::move(addr), endpoint = std::move(endpoint), 
         body = std::move(body), headers = std::move(headers)]
        (coro_http::coro_http_client& client) mutable -> async_simple::coro::Lazy<cinatra::resp_data> {
            auto uri = "http://" + std::move(addr) + std::move(endpoint);
            co_return co_await client.async_post(
                std::move(uri),
                std::move(body),
                cinatra::JSON,
                std::move(headers)
            );
        }
    );
}

async_simple::coro::Lazy<void> ConductorProxy::handle_stream_post_forward(
    coro_http::coro_http_response& resp,
    std::string addr,
    std::string endpoint,
    std::string body,
    std::unordered_map<std::string, std::string> headers)
{
    // SSE响应
    configure_sse_response(resp);

    // 连接声明周期
    auto conn = resp.get_conn();
    auto conn_ptr = std::make_shared<decltype(conn)>(std::move(conn));

    co_await stream_client_pools_->send_request(
        std::string(addr),
        [addr = std::move(addr), endpoint = std::move(endpoint), 
         body = std::move(body), headers = std::move(headers),
         conn_ptr]
        (coro_http::coro_http_client& client) mutable -> async_simple::coro::Lazy<void> {
            if (!client.has_chunked_callback()) {
                client.set_chunked_callback(create_inline_chunk_handler(conn_ptr));
            }
            auto uri = "http://" + std::move(addr) + std::move(endpoint);
            co_await client.async_post(
                std::move(uri),
                std::move(body),
                cinatra::JSON,
                std::move(headers)
            );
        }
    );
}

void ConductorProxy::configure_sse_response(coro_http::coro_http_response& resp) {
    resp.set_format_type(cinatra::format_type::chunked);
    resp.add_header("Content-Type", "text/event-stream");
    resp.add_header("Cache-Control", "no-cache");
    resp.add_header("Connection", "keep-alive");
}

std::unordered_map<std::string, std::string> 
ConductorProxy::build_forward_headers(const auto& original_headers) 
{
    std::unordered_map<std::string, std::string> headers;
    headers.reserve(original_headers.size() + 1);  // +1 为Connection头预留
    
    for (const auto& [k, v] : original_headers) {
        std::string_view key_sv(k);
        std::string_view value_sv(v);
        if (key_sv != "host" && key_sv != "connection" && key_sv != "content-length") {
            headers.emplace(key_sv, value_sv);
        }
    }
    
    headers.try_emplace("Connection", "keep-alive");
    return headers;
}

async_simple::coro::Lazy<void> ConductorProxy::forward_backend_response(
    coro_http::coro_http_response& resp,
    const tl::expected<cinatra::resp_data, std::errc>& result) 
{
    if (!result) {
        handle_forward_error(resp, "Forward request failed", 
                                static_cast<int>(result.error()));
        co_return;
    }

    const auto& response_data = result.value();
    if (response_data.net_err) {
        handle_forward_error(resp, "Network error: " + response_data.net_err.message(),
            response_data.net_err.value());
        co_return;
    }

    resp.set_status_and_content(
        static_cast<coro_http::status_type>(response_data.status),
        std::string(response_data.resp_body)
    );

    LOG(INFO) << "Successfully forwarded response to client, status: "
              << response_data.status
              << ", body size: " << response_data.resp_body.size();
}

void ConductorProxy::handle_forward_error(
    coro_http::coro_http_response& resp,
    const std::string& error_msg,
    int error_code) 
{
    resp.set_status_and_content(
        coro_http::status_type::bad_gateway,
        error_msg
    );
}
} // namespace mooncake_conductor
```

```c++
// conductor_utils.cpp
#include "conductor_utils.h"

#include <glog/logging.h>

#include <cstdlib>
#include <charconv>
#include <string>
#include <system_error>
#include <charconv>
#include <array>
#include <format>

namespace mooncake_conductor {

bool safe_env_to_positive_int(const char* env_name, int& out_value) {

    const char* env_value = std::getenv(env_name);
    if (env_value == nullptr) {
        LOG(WARNING) << "警告：环境变量 '" << env_name << "' 未设置。";
        return false;
    }

    std::string env_str(env_value);
    if (env_str.empty()) {
        LOG(ERROR) << "错误：环境变量 '" << env_name << "' 的值为空。";
        return false;
    }

    int num;
    auto [ptr, ec] = std::from_chars(env_str.data(), env_str.data() + env_str.size(), num);

    if (ec != std::errc()) {
        if (ec == std::errc::invalid_argument) {
            LOG(ERROR) << "错误：环境变量 '" << env_name << "' 的值 '" << env_str << "' 不是有效的数字格式。";
        } else if (ec == std::errc::result_out_of_range) {
            LOG(ERROR) << "错误：环境变量 '" << env_name << "' 的值 '" << env_str << "' 超出 int 类型的表示范围。";
        }
        return false;
    }

    if (ptr != env_str.data() + env_str.size()) {
        LOG(ERROR) << "错误：环境变量 '" << env_name << "' 的值 '" << env_str << "' 包含非数字后缀。";
        return false;
    }

    if (num <= 0) {
        LOG(ERROR) << "错误：环境变量 '" << env_name << "' 的值 " << num << " 不是正整数（必须大于0）。";
        return false;
    }

    out_value = num;
    return true;
}

std::string uuid_to_str(const std::pair<uint64_t, uint64_t>& my_pair) {
    std::array<char, 50> buffer1{}; // 预留足够空间存储两个uint64_t的字符串形式
    std::array<char, 50> buffer2{};
    
    auto [ptr1, ec1] = std::to_chars(buffer1.data(), buffer1.data() + buffer1.size(), my_pair.first);
    auto [ptr2, ec2] = std::to_chars(buffer2.data(), buffer2.data() + buffer2.size(), my_pair.second);
    
    if (ec1 == std::errc() && ec2 == std::errc()) {
        return std::string(buffer1.data(), ptr1) + std::string(buffer2.data(), ptr2);
    }
    // 如果转换失败，回退到to_string
    return std::to_string(my_pair.first) + std::to_string(my_pair.second);
}

Timer::Timer(std::string_view msg, std::source_location loc)
    : start_time(std::chrono::steady_clock::now())
    , message(msg)
    , location(loc) 
{
    if (!message.empty()) {
        LOG(INFO) << std::format("[{}:{}] {} - started\n", 
                               location.file_name(), location.line(), message);
    }
}

Timer::~Timer() {
    auto end_time = std::chrono::steady_clock::now();
    auto duration = std::chrono::duration_cast<std::chrono::milliseconds>(
        end_time - start_time);
    
    if (!message.empty()) {
        LOG(INFO) << std::format("[{}:{}] {} - completed in {}ms\n", 
                               location.file_name(), location.line(), 
                               message, duration.count());
    } else {
        LOG(INFO) << std::format("Operation completed in {}ms\n", duration.count());
    }
}

auto Timer::elapsed() const -> int64_t {
    auto current_time = std::chrono::steady_clock::now();
    return std::chrono::duration_cast<std::chrono::milliseconds>(
        current_time - start_time).count();
}

void Timer::reset() {
    start_time = std::chrono::steady_clock::now();
}

auto Timer::create(std::string_view msg) -> Timer {
    return Timer(msg);
}

}
```

```c++
// main.cpp
#include "conductor_proxy.h"
#include "mooncake_store_communication_layer.h"
#include "conductor_types.h"

#include <gflags/gflags.h>
#include <glog/logging.h>
#include <ylt/easylog/record.hpp>

#include <atomic>

namespace mooncake_conductor {

    ProxyServerArgs parse_args(int, char**);
    namespace test {
        void test_main(const ProxyServerArgs&);
    }
}

namespace {

std::atomic<bool> g_stop_flag{false};

void signal_handler(int signal) {
    LOG(INFO) << "\nreceive signal: " << signal << ", start stoping the server...";
    g_stop_flag.store(true, std::memory_order_relaxed);
}

void StartProxyServer(const mooncake_conductor::ProxyServerArgs& config) {
    std::signal(SIGINT, signal_handler);  // Ctrl+C
    std::signal(SIGTERM, signal_handler); // kill

    using namespace mooncake_conductor;
    
    // test::test_main(config); // TODO: 测试函数，需更改为UT

    ConductorProxy::Config conductor_proxy_config{};
    // TODO: 其它参数解析
    conductor_proxy_config.listen_port = config.port;
    conductor_proxy_config.enable_pd_separation = config.enable_pd_separation;

    auto conductor_proxy = std::make_unique<ConductorProxy>(conductor_proxy_config);

    for(const auto& each : config.prefiller_instances) {
        conductor_proxy->register_node(each.first, each.second, NodeCapability::PREFILL);
    }

    for(const auto& each : config.decoder_instances) {
        conductor_proxy->register_node(each.first, each.second, NodeCapability::DECODING);
    }
    
    for(const auto& each : config.mixed_instances) {
        conductor_proxy->register_node(each.first, each.second, NodeCapability::BOTH);
    }

    conductor_proxy->start();
    LOG(INFO) << "press Ctrl+C to stop server...";
    while (!g_stop_flag.load()) {
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }

    conductor_proxy->stop();
    LOG(INFO) << " server STOP finished. ";
}
}

int main(int argc, char* argv[]) {
    // Initialize Google Logging
    google::InitGoogleLogging(argv[0]);
    FLAGS_logtostderr = true; // Log to stderr by default
    
    // Initialize Google Flags
    gflags::SetUsageMessage("Mooncake Conductor - Distributed LLM Inference Proxy");
    gflags::SetVersionString("1.0");

    easylog::set_min_severity(easylog::Severity::WARN);
    mooncake_conductor::ProxyServerArgs config;
    try {
        config = mooncake_conductor::parse_args(argc, argv);
    } catch (const std::exception& e) {
        LOG(ERROR) << "Error parsing arguments: " << e.what();
        return 1;
    }
    StartProxyServer(config);

    google::ShutdownGoogleLogging();
    gflags::ShutDownCommandLineFlags();

    return 0;
}
//mooncake_conductor --port=8180 --mixed_hosts="127.0.0.1" --mixed_ports="8100" --mooncake_store_port=50098 --mooncake_store_host="10.175.119.75"
```


