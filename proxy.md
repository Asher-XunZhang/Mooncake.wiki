```c++
// conductor_proxy.h
#pragma once

#include <ylt/coro_http/coro_http_server.hpp>
#include <ylt/coro_http/coro_http_client.hpp>
#include <ylt/coro_io/client_pool.hpp>
#include <async_simple/coro/Lazy.h>
#include <boost/asio.hpp>

#include <unordered_map>
#include <vector>
#include <memory>
#include <atomic>
#include <mutex>
#include <string>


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
    struct Config {
        size_t connect_retry_count = 3;
        uint16_t listen_port = 8080;
        uint32_t max_connections_per_host = 32;
        uint32_t connect_timeout_ms = 1000;
        uint32_t stream_connect_timeout_ms = 30000;
        bool enable_mixed_deployment = true;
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
    
    async_simple::coro::Lazy<void> handle_get_forward(
        coro_http_request& req, coro_http_response& resp,
        std::shared_ptr<NodeInfo> node, std::string target_url,
        std::unordered_map<std::string, std::string> headers);
    
    async_simple::coro::Lazy<void> handle_normal_post_forward(
        coro_http_request& req,
        coro_http_response& resp,
        std::shared_ptr<NodeInfo> node,
        std::string target_url,
        std::unordered_map<std::string, std::string> headers);
    
    async_simple::coro::Lazy<void> handle_stream_post_forward(
        coro_http_request& req,
        coro_http_response& resp,
        std::shared_ptr<NodeInfo> node,
        std::string target_url,
        std::unordered_map<std::string, std::string> headers);
    
    std::unordered_map<std::string, std::string> 
        build_forward_headers(const auto& original_headers);

    std::function<async_simple::coro::Lazy<void>(std::string_view)> 
        create_chunk_handler(coro_http_response& resp);
    
    void configure_sse_response(coro_http_response& resp);
    
    async_simple::coro::Lazy<void> forward_backend_response(
        coro_http_response& resp,
        const tl::expected<cinatra::resp_data, std::errc>& result,
        std::string target_url);
    
    void handle_forward_error(
        coro_http_response& resp,
        const std::string& target_url,
        const std::string& error_msg,
        int error_code);

    SchedulingDecision make_scheduling_decision(
        coro_http_request& req,
        coro_http_response& resp);
    
    bool is_stream_req(coro_http_request& req);
    
    void update_client_pools(std::shared_ptr<NodeInfo> new_node_ptr, NodeCapability prev_cap);
    void update_node_categories(std::shared_ptr<NodeInfo> new_node_ptr, NodeCapability prev_cap);

    /********* fields **********/
    Config config_;
    
    std::vector<std::shared_ptr<NodeInfo>> registered_nodes_;
    std::vector<std::shared_ptr<NodeInfo>> prefill_capable_nodes_;
    std::vector<std::shared_ptr<NodeInfo>> decoding_capable_nodes_;
    std::vector<std::shared_ptr<NodeInfo>> mixed_capable_nodes_;
    
    std::shared_ptr<ClientPools> node_client_pools_;
    std::shared_ptr<ClientPools> stream_client_pools_;
    
    coro_http::coro_http_server http_server_;
    std::mutex pools_mutex_;
    std::mutex nodes_mutex_;
    std::atomic<bool> running_{false};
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
    std::vector<std::string> both_hosts;
    std::vector<int> both_ports;
    int max_retries;
    double retry_delay;
    std::vector<std::pair<std::string, int>> prefiller_instances;
    std::vector<std::pair<std::string, int>> decoder_instances;
    std::vector<std::pair<std::string, int>> both_instances;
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

namespace mooncake_conductor {
    bool safe_env_to_positive_int(const char*, int&);
    std::string uuid_to_str(const std::pair<uint64_t, uint64_t>&);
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
DEFINE_string(both_hosts, "", "Comma-separated list of prefiller hosts");
DEFINE_string(both_ports, "", "Comma-separated list of prefiller ports");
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
    args.both_hosts = split_str_list(FLAGS_both_hosts, ',');
    args.both_ports = parse_int_list(FLAGS_both_ports, ',');

    
    // validate host and port number match
    if (args.prefiller_hosts.size() != args.prefiller_ports.size()) {
        throw std::invalid_argument(
            "Number of prefiller hosts must match number of prefiller ports");
    }
    
    if (args.decoder_hosts.size() != args.decoder_ports.size()) {
        throw std::invalid_argument(
            "Number of decoder hosts must match number of decoder ports");
    }

    if (args.both_hosts.size() != args.both_ports.size()) {
        throw std::invalid_argument(
            "Number of both hosts must match number of both ports");
    }
    
    for (size_t i = 0; i < args.prefiller_hosts.size(); ++i) {
        args.prefiller_instances.emplace_back(args.prefiller_hosts[i], args.prefiller_ports[i]);
    }
    
    for (size_t i = 0; i < args.decoder_hosts.size(); ++i) {
        args.decoder_instances.emplace_back(args.decoder_hosts[i], args.decoder_ports[i]);
    }

    for (size_t i = 0; i < args.both_hosts.size(); ++i) {
        args.both_instances.emplace_back(args.both_hosts[i], args.both_ports[i]);
    }

    LOG(INFO) << "Conductor server port: " << args.port << ", host: " << args.host
              << ", prefiller hosts: " << FLAGS_prefiller_hosts
              << ", prefiller ports: " << FLAGS_prefiller_ports
              << ", decoder hosts: " << FLAGS_decoder_hosts
              << ", decoder ports: " << FLAGS_decoder_ports
              << ", both hosts: " << FLAGS_both_hosts
              << ", both ports: " << FLAGS_both_ports;
    
    return args;
}

}
```

```c++
//  conductor_proxy.cpp
#include "conductor_proxy.h"
#include "conductor_utils.h"
#include "types.h"

#include <nlohmann/json.hpp>
#include <glog/logging.h>

#include <algorithm>
#include <chrono>
#include <random>
#include <thread>
#include <ranges>
#include <future>


namespace mooncake_conductor {

ConductorProxy::ConductorProxy(const Config& config)
    : config_(config),
      node_client_pools_(std::make_shared<ClientPools>()),
      stream_client_pools_(std::make_shared<ClientPools>()),
      http_server_(std::thread::hardware_concurrency(), config.listen_port) {
    using namespace coro_http;
    prefill_capable_nodes_.clear();
    decoding_capable_nodes_.clear();
    mixed_capable_nodes_.clear();

    http_server_.set_http_handler<GET, POST>(
        R"(/(.*))",
        [this](coro_http_request& req, coro_http_response& resp) 
            -> async_simple::coro::Lazy<void> {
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
    std::lock_guard<std::mutex> lock(nodes_mutex_);
    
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
    
    // TODO: 不再全量清空，仅做增量处理
    update_node_categories(new_node_ptr, prev_cap);
    update_client_pools(new_node_ptr, prev_cap);
    
    LOG(INFO) << "mixed_capable_nodes_ " << mixed_capable_nodes_.size() << " nodes";
    LOG(INFO) << "prefill_capable_nodes_ " << prefill_capable_nodes_.size() << " nodes";
    LOG(INFO) << "decoding_capable_nodes_ " << decoding_capable_nodes_.size() << " nodes";
    LOG(INFO)  << "Node " << host << ":" << port << "has been registed";
}


void ConductorProxy::update_client_pools(std::shared_ptr<NodeInfo> new_node_ptr, NodeCapability prev_cap) {
    std::lock_guard<std::mutex> lock(pools_mutex_);
    
    auto node_key = new_node_ptr->get_node_key();
    NodeCapability curr_cap = new_node_ptr->get_capability();
    
    if (prev_cap == curr_cap) {
        return;
    }
    
    // 配置参数
    coro_io::client_pool<HttpClient>::pool_config non_stream_pool_cfg;
    non_stream_pool_cfg.max_connection = config_.max_connections_per_host;
    non_stream_pool_cfg.idle_timeout = std::chrono::milliseconds(config_.connect_timeout_ms);
    non_stream_pool_cfg.connect_retry_count = config_.connect_retry_count;
    
    coro_io::client_pool<HttpClient>::pool_config stream_pool_cfg;
    stream_pool_cfg.max_connection = config_.max_connections_per_host / 2;
    stream_pool_cfg.idle_timeout = std::chrono::milliseconds(config_.stream_connect_timeout_ms);
    stream_pool_cfg.connect_retry_count = config_.connect_retry_count;
    
    // 分析之前和当前的能力需求
    bool prev_needs_stream = (prev_cap == NodeCapability::DECODING) || 
                            (prev_cap == NodeCapability::BOTH) ||
                            (config_.enable_mixed_deployment && prev_cap == NodeCapability::BOTH);
    
    bool curr_needs_stream = (curr_cap == NodeCapability::DECODING) || 
                            (curr_cap == NodeCapability::BOTH) ||
                            (config_.enable_mixed_deployment && curr_cap == NodeCapability::BOTH);
    
    // 非流式连接池：所有节点都需要，始终更新
    auto non_stream_pool = node_client_pools_->at(node_key, non_stream_pool_cfg);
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
        auto stream_pool = stream_client_pools_->at(node_key, stream_pool_cfg);
        if (!stream_pool) {
            LOG(ERROR) << "Failed to create stream client pool for node: " << node_key;
        } else {
            LOG(INFO) << "Created stream pool for " << node_key << " (capability changed)";
        }
    } else if (curr_needs_stream) {
        // 持续需要流式池：更新配置
        auto stream_pool = stream_client_pools_->at(node_key, stream_pool_cfg);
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
    LOG(INFO) << "Mooncake Conductor stopped" << std::endl;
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

    std::shared_ptr<NodeInfo> target_node;

    // 1. 分类请求
    auto category = classify_request(req);
    
    if (category == RequestCategory::INFERENCE) {
        // target_node = make_scheduling_decision(req); // TODO: 增加决策的逻辑，选择最佳prefill节点或混部节点
        target_node = mixed_capable_nodes_[0]; 
    } else {
        // 拒绝通过其它端点访问Conductor
        resp.set_status_and_content(cinatra::status_type::method_not_allowed, 
                                   "Non-inference endpoints are currently "
                                   "not supported for accessing Mooncake Conductor");
        co_return;
    } 
    
    if (!target_node) {
        resp.set_status_and_content(cinatra::status_type::internal_server_error, 
                                   "Failed to select target node");
        co_return;
    }
    
    co_await direct_forward(req, resp, target_node);
}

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
    const auto [target_url, headers] = prepare_forward_context(req, node);
    LOG(INFO) << "Forwarding to " << target_url;

    try {
        // 3. 分发到具体处理逻辑
        if (req.get_method() == "GET") {
            co_await handle_get_forward(req, resp, node, target_url, headers);
        } 
        else if (req.get_method() == "POST") {
            if (is_stream_req(req)) {
                co_await handle_stream_post_forward(req, resp, node, target_url, headers);
            } else {
                co_await handle_normal_post_forward(req, resp, node, target_url, headers);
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

std::pair<std::string, std::unordered_map<std::string, std::string>> 
ConductorProxy::prepare_forward_context(
    coro_http::coro_http_request& req,
    const std::shared_ptr<NodeInfo>& node) 
{
    auto target_url = "http://" + node->get_node_key() + std::string(req.get_url());
    auto headers = build_forward_headers(req.get_headers());
    headers["Connection"] = "keep-alive";
    return {std::move(target_url), std::move(headers)};
}

async_simple::coro::Lazy<void> ConductorProxy::handle_get_forward(
    coro_http::coro_http_request& req,
    coro_http::coro_http_response& resp,
    std::shared_ptr<NodeInfo> node,
    std::string target_url,
    std::unordered_map<std::string, std::string> headers) 
{
    auto result = co_await node_client_pools_->send_request(
        node->get_node_key(),
        [&](coro_http::coro_http_client& client) -> async_simple::coro::Lazy<cinatra::resp_data> {
            co_return co_await client.async_get(std::move(target_url), std::move(headers));
        }
    );
    co_await forward_backend_response(resp, result, std::move(target_url));
}

async_simple::coro::Lazy<void> ConductorProxy::handle_normal_post_forward(
    coro_http::coro_http_request& req,
    coro_http::coro_http_response& resp,
    std::shared_ptr<NodeInfo> node,
    std::string target_url,
    std::unordered_map<std::string, std::string> headers) 
{
    auto content = std::string(req.get_body());

    auto result = co_await node_client_pools_->send_request(
        node->get_node_key(),
        [&](coro_http::coro_http_client& client) -> async_simple::coro::Lazy<cinatra::resp_data> {
            co_return co_await client.async_post(
                std::move(target_url),
                std::move(content),
                cinatra::JSON,
                std::move(headers)
            );
        }
    );
    co_await forward_backend_response(resp, result, std::move(target_url));
}

async_simple::coro::Lazy<void> ConductorProxy::handle_stream_post_forward(
    coro_http::coro_http_request& req,
    coro_http::coro_http_response& resp,
    std::shared_ptr<NodeInfo> node,
    std::string target_url,
    std::unordered_map<std::string, std::string> headers) 
{
    // SSE响应
    configure_sse_response(resp);

    // 回调处理器
    auto chunk_handler = create_chunk_handler(resp);

    co_await stream_client_pools_->send_request(
        node->get_node_key(),
        [&](coro_http::coro_http_client& client) -> async_simple::coro::Lazy<void> {
            if (!client.has_chunked_callback()) {
                client.set_chunked_callback(std::move(chunk_handler));
            }
            co_await client.async_post(
                std::move(target_url),
                std::string(req.get_body()),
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
    for (const auto& [k, v] : original_headers) {
        if (k != "host" && k != "connection" && k != "content-length") {
            headers.emplace(std::string(k), std::string(v));
        }
    }
    headers.emplace("Connection", "keep-alive");
    return headers;
}

std::function<async_simple::coro::Lazy<void>(std::string_view)> 
ConductorProxy::create_chunk_handler(coro_http::coro_http_response& resp) 
{
    bool has_begin = false;
    return [&resp, has_begin = std::move(has_begin)]
           (std::string_view data) mutable -> async_simple::coro::Lazy<void> {
        if (!has_begin) {
            has_begin = co_await resp.get_conn()->begin_chunked();
        }
        co_await resp.get_conn()->write_chunked(data);

        if (data.starts_with(SSE_END_TOKEN)) {
            co_await resp.get_conn()->end_chunked();
        }
    };
}

async_simple::coro::Lazy<void> ConductorProxy::forward_backend_response(
    coro_http::coro_http_response& resp,
    const tl::expected<cinatra::resp_data, std::errc>& result,
    std::string target_url) 
{
    if (!result) {
        handle_forward_error(resp, target_url, 
            "Forward request failed", 
            static_cast<int>(result.error()));
        co_return;
    }

    const auto& response_data = result.value();
    if (response_data.net_err) {
        handle_forward_error(resp, target_url,
            "Network error: " + response_data.net_err.message(),
            response_data.net_err.value());
        co_return;
    }

    if (response_data.status != 200) {
        LOG(WARNING) << "Non-200 response from " << target_url
                     << ", status: " << response_data.status;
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
    const std::string& target_url,
    const std::string& error_msg,
    int error_code) 
{
    LOG(ERROR) << "Forwarding error to " << target_url
               << " [code:" << error_code << "]: " << error_msg;
    resp.set_status_and_content(
        coro_http::status_type::bad_gateway,
        error_msg
    );
}


} // namespace mooncake_conductor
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

    auto conductor_proxy = std::make_unique<ConductorProxy>(conductor_proxy_config);

    for(const auto& each : config.prefiller_instances) {
        conductor_proxy->register_node(each.first, each.second, NodeCapability::PREFILL);
    }

    for(const auto& each : config.decoder_instances) {
        conductor_proxy->register_node(each.first, each.second, NodeCapability::DECODING);
    }
    
    for(const auto& each : config.both_instances) {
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
//mooncake_conductor --port=8180 --both_hosts="127.0.0.1" --both_ports="8100" --mooncake_store_port=50098 --mooncake_store_host="10.175.119.75"
```

```c++
// test_main.cpp
#include "request_handler.h"
#include "conductor_types.h"
#include "hash.h"
#include "block_serializer.h"
#include "mooncake_store_communication_layer.h"
#include "prefill_planner.h"
#include "replica.h"
#include "allocator.h"
#include "adapter_factory.h"

#include <nlohmann/json.hpp>
#include <glog/logging.h>

#include <memory>
#include <string>
#include <iostream>
#include <iomanip>
#include <sstream>
#include <cassert>


namespace mooncake_conductor::test {

void test_mooncake_store_communication_layer(const ProxyServerArgs& configs) {
    auto mooncake_store_addr = configs.mooncake_store_host + ":" +std::to_string(configs.mooncake_store_port);
    LOG(INFO) << "尝试第一次读取Mooncake Store (" << mooncake_store_addr << ")...";
    auto mscl = std::make_unique<MooncakeStoreCommunicationLayer>(mooncake_store_addr);

    auto result = mscl->GetReplicaList("/data1/Qwen2.5-7B-Instruct/@1@0@e19dbfc0afa29fc078aaf903ec4199a0f744a7a8d7126d2417d0e257d4d51ab9");
    if (result.has_value()) {
        LOG(INFO) << "成功获取副本列表！";
        const auto& response = result.value();
        LOG(INFO) << "副本数量: " << response.replicas.size();
    } else {
        LOG(ERROR) << "获取副本列表失败，错误码: " 
                    << mooncake::toString(result.error());
    }
}


struct TestCase {
    std::string description;
    std::string serialized_hex;
    std::string expected_hash;
};

void run_consistency_test() {
    std::vector<TestCase> test_cases = {
        {
            "区块1: tokens [1,2,3,4,5]",
            "80059534000000000000004320000000000000000000000000000000000000000000000000000000000000000094284b014b024b034b044b0574944e87942e",
            "62a05fac03f5470c9e1e66b43447b1cb321ec98e3afb509f531d0781dde12d52"
        },
        {
            "区块2: tokens [6,7,8,9,10]", 
            "8005953400000000000000432062a05fac03f5470c9e1e66b43447b1cb321ec98e3afb509f531d0781dde12d5294284b064b074b084b094b0a74944e87942e",
            "3b3f53cad691850fca841706606c71b1320e0515cca38dec3b48f3e3722052be"
        }
    };
    
    LOG(INFO) << "开始哈希一致性测试...\n";
    
    bool all_passed = true;
    
    for (const auto& test_case : test_cases) {
        LOG(INFO) << "测试: " << test_case.description;
        LOG(INFO) << "序列化数据长度: " << test_case.serialized_hex.length() / 2 << " 字节";
        
        auto serialized_data = hex_to_bytes(test_case.serialized_hex);
        
        auto hash_result = sha256(serialized_data);
        auto hash_hex = bytes_to_hex(hash_result);
        
        LOG(INFO) << "计算哈希: " << hash_hex;
        LOG(INFO) << "预期哈希: " << test_case.expected_hash;
        
        bool passed = (hash_hex == test_case.expected_hash);
        LOG(INFO) << "结果: " << (passed ? "通过" : "失败");
        LOG(INFO) << "---";
        
        if (!passed) {
            all_passed = false;
        }
    }
    
    LOG(INFO) << "总体结果: " << (all_passed ? "所有测试通过!" : "有测试失败!");

    assert(all_passed);
}

void verify_none_hash() {
    LOG(INFO) << "验证NONE_HASH值:";
    LOG(INFO) << "NONE_HASH (十六进制): " << bytes_to_hex(NONE_HASH);
    LOG(INFO) << "NONE_HASH 长度: " << NONE_HASH.size() << " 字节";
    
    bool is_all_zero = true;
    for (auto byte : NONE_HASH) {
        if (byte != 0) {
            is_all_zero = false;
            break;
        }
    }
    LOG(INFO) << "NONE_HASH 全为零: " << (is_all_zero ? "是" : "否");
}

void test_serializer() {
    try {
        BlockSerializer serializer;
        
        std::vector<int64_t> token_ids = {1, 2, 3, 4, 5, 6, 7, 8, 9, 10};
        size_t block_size = 5;
        
        auto serialized_blocks = serializer.serialize_blocks(token_ids, block_size);
        
        LOG(INFO) << "成功序列化 " << serialized_blocks.size() << " 个数据块";
        
        for (size_t i = 0; i < serialized_blocks.size(); ++i) {
            const auto& block = serialized_blocks[i];
            LOG(INFO) << "数据块 " << i + 1 << ": " << block.size() << " 字节";
            
            std::string hex_str = BlockSerializer::to_hex(block);
            LOG(INFO) << "十六进制: " << hex_str << "";
            
            // 验证哈希
            auto hash_value = sha256(block);
            LOG(INFO) << "SHA256哈希: " << BlockSerializer::to_hex(hash_value);
            LOG(INFO) << "---";
        }
        
        LOG(INFO) << "✓ 序列化完成n";
        
    } catch (const std::exception& e) {
        LOG(ERROR) << "错误: " << e.what();
    }
}

void test_api_endpoint_adapter() {
    namespace nl = nlohmann;
    // verify adapter registration
    auto adapter = EndpointAdapterFactory::createAdapter("vllm");
    assert(adapter && "VLLM adapter should be registered");
    LOG(INFO) << "[TEST] Adapter created successfully";

    const std::string base_url = "http://localhost:8000";

    // verify health endpoint
    std::string health_ep = adapter->buildHealthEndpoint(base_url);
    assert(health_ep == "http://localhost:8000/health" && "Health endpoint mismatch");
    LOG(INFO) << "[TEST] Health endpoint verified";

    // verify completions endpoint
    std::string completions_ep = adapter->buildCompletionsEndpoint(base_url);
    assert(completions_ep == "http://localhost:8000/v1/completions" && "Completions endpoint mismatch");
    LOG(INFO) << "[TEST] Completions endpoint verified"; 

    // verify chat/completions endpoint
    std::string chat_completions_ep = adapter->buildChatCompletionsEndpoint(base_url);
    assert(chat_completions_ep == "http://localhost:8000/v1/chat/completions" && "Chat Completions endpoint mismatch");
    LOG(INFO) << "[TEST] Chat/Completions endpoint verified"; 

    // verify tokenization endpoint
    std::string tokenize_ep = adapter->buildTokenizeEndpoint(base_url);
    assert(tokenize_ep == "http://localhost:8000/v1/tokenize" && "Tokenize endpoint mismatch");
    LOG(INFO) << "[TEST] Tokenization endpoint verified";
    

    // verify config endpoint
    std::string config_ep = adapter->buildConfigEndpoint(base_url);
    assert(config_ep == "http://localhost:8000/v1/models" && "Config endpoint mismatch");
    LOG(INFO) << "[TEST] Config request verified";

    LOG(INFO) << "[SUCCESS] All adapter tests passed!";
    internal::AdapterInitializer::cleanup();
}

static mooncake::Replica::Descriptor make_memory_replica_desc(
    const std::string& endpoint,
    std::uint64_t size = 1024) {
    mooncake::Replica::Descriptor desc;
    desc.status = mooncake::ReplicaStatus::COMPLETE;

    mooncake::MemoryDescriptor mem;
    mooncake::AllocatedBuffer::Descriptor buf_desc;
    buf_desc.size_ = size;
    buf_desc.buffer_address_ = 0;  // not used in this test
    buf_desc.transport_endpoint_ = endpoint;

    mem.buffer_descriptors.push_back(buf_desc);
    desc.descriptor_variant = mem;
    return desc;
}

void test_prefill_planner() {
    using mooncake_conductor::PrefillPlanner;
    using mooncake_conductor::BestPrefillResult;

    LOG(INFO) << "[TEST] PrefillPlanner longest-prefix / best-node selection";

    std::vector<std::string> keys = {"k1", "k2", "k3"};

    std::vector<tl::expected<GetReplicaListResponse, ErrorCode>> results;
    results.resize(keys.size());

    /**
     * Scenario:
     * - NodeA has replicas for k1, k2
     * - NodeB has replicas for k1, k3
     * - NodeC has replicas for k1, k2, k3
     * So the best node should be NodeC with prefix "k3"
     */
    // k1
        {
        GetReplicaListResponse resp;
        resp.replicas.push_back(make_memory_replica_desc("NodeA:9000"));
        resp.replicas.push_back(make_memory_replica_desc("NodeB:9000"));
        resp.replicas.push_back(make_memory_replica_desc("NodeC:9000"));
        results[0] = resp;
    }
    
    // k2
    {
        GetReplicaListResponse resp;
        resp.replicas.push_back(make_memory_replica_desc("NodeA:9000"));
        resp.replicas.push_back(make_memory_replica_desc("NodeC:9000"));
        results[1] = resp;
    }

    // K3
    {
        GetReplicaListResponse resp;
        resp.replicas.push_back(make_memory_replica_desc("NodeC:9000"));
        results[2] = resp;
    }

    PrefillPlanner planner{};
    BestPrefillResult result = planner.find_best_prefill(keys, results);

    LOG(INFO) << "  hit: " << std::boolalpha << result.hit;
    LOG(INFO) << "  best_index: " << result.best_index;
    LOG(INFO) << "  best_key: " << result.best_key;
    LOG(INFO) << "  node_id: " << result.node_id;

    assert(result.hit && "PrefillPlanner should find a hit");
    assert(result.best_index == 2 && "Best index should be 2 (k3)");
    assert(result.best_key == "k3" && "Best key should be k3");
    assert(result.node_id == "NodeC:9000" && "Best node should be NodeC:9000");

    LOG(INFO) << "[TEST] PrefillPlanner longest-prefix / best-node selection PASSED";
}

void test_main(const ProxyServerArgs& configs) {
    test_mooncake_store_communication_layer(configs);
    LOG(INFO) << "-----------------------------------------------";
    // verify_none_hash();
    // LOG(INFO) << "-----------------------------------------------";
    // run_consistency_test();
    // LOG(INFO) << "-----------------------------------------------";
    test_serializer();
    LOG(INFO) << "-----------------------------------------------";
    test_api_endpoint_adapter();
    LOG(INFO) << "-----------------------------------------------";
    test_prefill_planner();
    LOG(INFO) << "-----------------------------------------------";
}

}
```

