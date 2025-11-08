```c++
// adapter_factory.h
#pragma once
#include "api_endpoint_adapter.h"
#include <memory>
#include <unordered_map>
#include <iostream>
#include <functional>

namespace mooncake {

// ============ 类型擦除包装器 ============
    template<typename AdapterType>
    class EndpointAdapterWrapper : public IEndpointAdapter {
        AdapterType adapter_;

    public:
        HttpRequest createTokenizationRequest(
                std::string_view prompt, std::string_view endpoint) const override {
            return adapter_.createTokenizationRequest(prompt, endpoint);
        }

        TokenizationResult parseTokenizationResponse(
                std::string_view raw_response) const override {
            return adapter_.parseTokenizationResponse(raw_response);
        }

        HttpRequest createConfigRequest(std::string_view endpoint) const override {
            return adapter_.createConfigRequest(endpoint);
        }

        EngineConfig parseConfigResponse(std::string_view raw_response) const override {
            return adapter_.parseConfigResponse(raw_response);
        }

        HttpRequest createMetricsRequest(std::string_view endpoint) const override {
            return adapter_.createMetricsRequest(endpoint);
        }

        LoadMetrics parseMetricsResponse(std::string_view raw_response) const override {
            return adapter_.parseMetricsResponse(raw_response);
        }

        HttpRequest createHealthRequest(std::string_view endpoint) const override {
            return adapter_.createHealthRequest(endpoint);
        }

        bool parseHealthResponse(std::string_view raw_response) const override {
            return adapter_.parseHealthResponse(raw_response);
        }

        std::string buildConfigEndpoint(std::string_view base_url) const override {
            return adapter_.buildConfigEndpoint(base_url);
        }

        std::string buildMetricsEndpoint(std::string_view base_url) const override {
            return adapter_.buildMetricsEndpoint(base_url);
        }

        std::string buildTokenizeEndpoint(std::string_view base_url) const override {
            return adapter_.buildTokenizeEndpoint(base_url);
        }

        std::string getFrameworkType() const override {
            return adapter_.getFrameworkType();
        }
    };

// ============ 适配器工厂 ============
    class EndpointAdapterFactory {
    private:
        using AdapterCreator = std::function<std::unique_ptr<IEndpointAdapter>()>;
        using AdapterRegistry = std::unordered_map<std::string, AdapterCreator>;

    public:
        template<typename AdapterType>
        static void autoRegister() {
            constexpr auto framework_type = AdapterType::getFrameworkTypeImpl();
            static_assert(!std::string_view(framework_type).empty(),
                          "Framework type must not be empty");

            std::string type_str(framework_type);
            getRegistry()[type_str] = []() {
                return std::make_unique<EndpointAdapterWrapper<AdapterType>>();
            };

            std::cout << "[AdapterFactory] Registered: " << type_str << std::endl;
        }

        static std::unique_ptr<IEndpointAdapter> createAdapter(std::string_view framework_type) {
            auto& registry = getRegistry();
            std::string type_str(framework_type);

            auto it = registry.find(type_str);
            if (it != registry.end() && it->second) {
                return it->second();
            }

            std::cerr << "[AdapterFactory] Unknown framework: " << framework_type
                      << ". Available: ";
            for (const auto& pair : registry) {
                std::cerr << pair.first << " ";
            }
            std::cerr << std::endl;

            return nullptr;
        }

        static std::vector<std::string> getSupportedFrameworks() {
            std::vector<std::string> frameworks;
            for (const auto& pair : getRegistry()) {
                frameworks.push_back(pair.first);
            }
            return frameworks;
        }

    private:
        static AdapterRegistry& getRegistry() {
            static AdapterRegistry registry;
            return registry;
        }
    };

// ============ 自动注册代理 ============
    template<typename AdapterType>
    class AutoRegisterProxy {
    private:
        struct AutoRegistrar {
            AutoRegistrar() {
                EndpointAdapterFactory::template autoRegister<AdapterType>();
            }
        };

        static inline AutoRegistrar auto_registrar_{};

    public:
        AutoRegisterProxy() { (void)auto_registrar_; }
    };

} // namespace mooncake
```


```c++
// api_endpoint_adapter.h
#pragma once
#include "common_types.h"
#include <string>
#include <string_view>
#include <memory>

namespace mooncake {

// ============ 您的接口设计实现 ============
    class IEndpointAdapter {
    public:
        virtual ~IEndpointAdapter() = default;

        // === 编码功能：构造请求 ===
        [[nodiscard]] virtual HttpRequest createTokenizationRequest(
                std::string_view prompt,
                std::string_view endpoint) const = 0;

        [[nodiscard]] virtual TokenizationResult parseTokenizationResponse(
                std::string_view raw_response) const = 0;

        // === 配置获取：构造请求 ===
        [[nodiscard]] virtual HttpRequest createConfigRequest(
                std::string_view endpoint) const = 0;

        [[nodiscard]] virtual EngineConfig parseConfigResponse(
                std::string_view raw_response) const = 0;

        // === 指标获取：构造请求 ===
        [[nodiscard]] virtual HttpRequest createMetricsRequest(
                std::string_view endpoint) const = 0;

        [[nodiscard]] virtual LoadMetrics parseMetricsResponse(
                std::string_view raw_response) const = 0;

        // === 健康检查：构造请求 ===
        [[nodiscard]] virtual HttpRequest createHealthRequest(
                std::string_view endpoint) const = 0;

        [[nodiscard]] virtual bool parseHealthResponse(
                std::string_view raw_response) const = 0;

        // === 端点构建辅助 ===
        [[nodiscard]] virtual std::string buildConfigEndpoint(
                std::string_view base_url) const = 0;

        [[nodiscard]] virtual std::string buildMetricsEndpoint(
                std::string_view base_url) const = 0;

        [[nodiscard]] virtual std::string buildTokenizeEndpoint(
                std::string_view base_url) const = 0;

        [[nodiscard]] virtual std::string getFrameworkType() const = 0;
    };

// ============ CRTP基类模板（实现您的接口） ============
    template<typename Derived>
    class APIEndpointAdapter : public IEndpointAdapter {
    public:
        // === 编码功能实现 ===
        [[nodiscard]] HttpRequest createTokenizationRequest(
                std::string_view prompt, std::string_view endpoint) const override {
            return derived().createTokenizationRequestImpl(prompt, endpoint);
        }

        [[nodiscard]] TokenizationResult parseTokenizationResponse(
                std::string_view raw_response) const override {
            return derived().parseTokenizationResponseImpl(raw_response);
        }

        // === 配置获取实现 ===
        [[nodiscard]] HttpRequest createConfigRequest(std::string_view endpoint) const override {
            return derived().createConfigRequestImpl(endpoint);
        }

        [[nodiscard]] EngineConfig parseConfigResponse(std::string_view raw_response) const override {
            return derived().parseConfigResponseImpl(raw_response);
        }

        // === 指标获取实现 ===
        [[nodiscard]] HttpRequest createMetricsRequest(std::string_view endpoint) const override {
            return derived().createMetricsRequestImpl(endpoint);
        }

        [[nodiscard]] LoadMetrics parseMetricsResponse(std::string_view raw_response) const override {
            return derived().parseMetricsResponseImpl(raw_response);
        }

        // === 健康检查实现 ===
        [[nodiscard]] HttpRequest createHealthRequest(std::string_view endpoint) const override {
            return derived().createHealthRequestImpl(endpoint);
        }

        [[nodiscard]] bool parseHealthResponse(std::string_view raw_response) const override {
            return derived().parseHealthResponseImpl(raw_response);
        }

        // === 端点构建实现 ===
        [[nodiscard]] std::string buildConfigEndpoint(std::string_view base_url) const override {
            return std::string{derived().buildConfigEndpointImpl(base_url)};
        }

        [[nodiscard]] std::string buildMetricsEndpoint(std::string_view base_url) const override {
            return std::string{derived().buildMetricsEndpointImpl(base_url)};
        }

        [[nodiscard]] std::string buildTokenizeEndpoint(std::string_view base_url) const override {
            return std::string{derived().buildTokenizeEndpointImpl(base_url)};
        }

        [[nodiscard]] std::string getFrameworkType() const override {
            return std::string{derived().getFrameworkTypeImpl()};
        }

    protected:
        // === 工具方法 ===
        static HttpRequest createGetRequest(std::string_view url) {
            return HttpRequest{std::string(url), "GET", {}, {}};
        }

        static HttpRequest createPostRequest(std::string_view url, std::string_view body) {
            return HttpRequest{std::string(url), "POST", {}, std::string(body)};
        }

        static std::string buildUrl(std::string_view base_url, std::string_view path) {
            if (base_url.empty()) return std::string(path);
            if (path.empty()) return std::string(base_url);

            if (base_url.back() == '/' && path.front() == '/') {
                return std::string(base_url) + std::string(path.substr(1));
            } else if (base_url.back() != '/' && path.front() != '/') {
                return std::string(base_url) + "/" + std::string(path);
            }
            return std::string(base_url) + std::string(path);
        }

    private:
        // CRTP辅助方法
        Derived& derived() { return static_cast<Derived&>(*this); }
        const Derived& derived() const { return static_cast<const Derived&>(*this); }
    };

} // namespace mooncake
```


```c++
// common_types.h
#pragma once
#include <string>
#include <vector>
#include <unordered_map>
#include <cstdint>

namespace mooncake {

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

} // namespace mooncake
```


```c++
vllm_endpoint_adapter.h
#pragma once
#include "api_endpoint_adapter.h"
#include "adapter_factory.h"
#include <sstream>
#include <algorithm>
#include <optional>

namespace mooncake {

    class VLLMEndpointAdapter : public APIEndpointAdapter<VLLMEndpointAdapter> {
    public:
        // ============ 框架标识 ============
        static constexpr std::string_view getFrameworkTypeImpl() {
            return "vllm";
        }

        // ============ Tokenization实现 ============
        HttpRequest createTokenizationRequestImpl(
                std::string_view prompt, std::string_view endpoint) const {

            HttpRequest request;
            request.url = std::string(endpoint);
            request.method = "POST";
            request.headers = {
                    {"Content-Type", "application/json"},
                    {"Accept", "application/json"}
            };
            request.body = buildTokenizationBody(prompt);

            return request;
        }

        TokenizationResult parseTokenizationResponseImpl(
                std::string_view raw_response) const {

            TokenizationResult result;

            try {
                // 简化的VLLM响应解析
                if (auto tokens = extractJsonArray(raw_response, "tokens")) {
                    result.token_ids = std::move(*tokens);
                    result.token_count = result.token_ids.size();
                }

                result.model_name = extractJsonString(raw_response, "model_name").value_or("unknown");
                result.truncated = extractJsonBool(raw_response, "truncated").value_or(false);

                if (auto error = extractJsonString(raw_response, "error")) {
                    result.error_message = std::move(*error);
                }

            } catch (const std::exception& e) {
                result.error_message = std::string("VLLM tokenization解析错误: ") + e.what();
            }

            return result;
        }

        // ============ 配置获取实现 ============
        HttpRequest createConfigRequestImpl(std::string_view endpoint) const {
            return createGetRequest(endpoint);
        }

        EngineConfig parseConfigResponseImpl(std::string_view raw_response) const {
            EngineConfig config;

            config.model_name = extractJsonString(raw_response, "model_name").value_or("unknown");
            config.tensor_parallel_size = extractJsonInt(raw_response, "tensor_parallel_size").value_or(1);
            config.pipeline_parallel_size = extractJsonInt(raw_response, "pipeline_parallel_size").value_or(1);
            config.max_sequence_length = extractJsonInt(raw_response, "max_sequence_length").value_or(4096);
            config.dtype = extractJsonString(raw_response, "dtype").value_or("float16");
            config.block_size = extractJsonInt(raw_response, "block_size").value_or(128);

            return config;
        }

        // ============ 指标获取实现 ============
        HttpRequest createMetricsRequestImpl(std::string_view endpoint) const {
            return createGetRequest(endpoint);
        }

        LoadMetrics parseMetricsResponseImpl(std::string_view raw_response) const {
            LoadMetrics metrics;

            // 先尝试Prometheus格式
            if (isPrometheusMetrics(raw_response)) {
                metrics = parsePrometheusMetrics(raw_response);
            }
                // 再尝试JSON格式
            else {
                metrics = parseJsonMetrics(raw_response);
            }

            metrics.is_healthy = (metrics.gpu_utilization >= 0 && metrics.gpu_utilization <= 1.0);
            return metrics;
        }

        // ============ 健康检查实现 ============
        HttpRequest createHealthRequestImpl(std::string_view endpoint) const {
            return createGetRequest(buildUrl(endpoint, "/health"));
        }

        bool parseHealthResponseImpl(std::string_view raw_response) const {
            // 简单检查：包含"healthy"或状态码为200
            return raw_response.find("\"healthy\":true") != std::string_view::npos ||
                   raw_response.find("\"status\":\"healthy\"") != std::string_view::npos ||
                   raw_response.find("200") != std::string_view::npos;
        }

        // ============ 端点构建实现 ============
        std::string buildConfigEndpointImpl(std::string_view base_url) const {
            return buildUrl(base_url, "/v1/models");
        }

        std::string buildMetricsEndpointImpl(std::string_view base_url) const {
            return buildUrl(base_url, "/metrics");
        }

        std::string buildTokenizeEndpointImpl(std::string_view base_url) const {
            return buildUrl(base_url, "/v1/tokenize");
        }

    private:
        // ============ 私有工具方法 ============
        std::string buildTokenizationBody(std::string_view prompt) const {
            std::ostringstream oss;
            oss << R"({"text":")" << escapeJsonString(prompt)
                << R"(","return_tokens":true})";
            return oss.str();
        }

        static std::string escapeJsonString(std::string_view str) {
            std::string result;
            result.reserve(str.length());

            for (char c : str) {
                switch (c) {
                    case '"': result += "\\\""; break;
                    case '\\': result += "\\\\"; break;
                    case '\n': result += "\\n"; break;
                    case '\r': result += "\\r"; break;
                    case '\t': result += "\\t"; break;
                    default: result += c; break;
                }
            }
            return result;
        }

        // JSON解析工具（简化实现）
        static std::optional<std::vector<int>> extractJsonArray(std::string_view json, std::string_view key) {
            std::string pattern = "\"" + std::string(key) + "\":";
            auto pos = json.find(pattern);
            if (pos == std::string_view::npos) return std::nullopt;

            pos += pattern.length();
            auto array_start = json.find('[', pos);
            if (array_start == std::string_view::npos) return std::nullopt;

            auto array_end = json.find(']', array_start);
            if (array_end == std::string_view::npos) return std::nullopt;

            std::string array_str(json.substr(array_start + 1, array_end - array_start - 1));
            return parseCommaSeparatedInts(array_str);
        }

        static std::optional<std::string> extractJsonString(std::string_view json, std::string_view key) {
            std::string pattern = "\"" + std::string(key) + "\": \"";
            auto pos = json.find(pattern);
            if (pos == std::string_view::npos) return std::nullopt;

            pos += pattern.length();
            auto end = json.find('"', pos);
            if (end == std::string_view::npos) return std::nullopt;

            return std::string(json.substr(pos, end - pos));
        }

        static std::optional<int> extractJsonInt(std::string_view json, std::string_view key) {
            if (auto str = extractJsonString(json, key)) {
                try {
                    return std::stoi(*str);
                } catch (...) {
                    return std::nullopt;
                }
            }
            return std::nullopt;
        }

        static std::optional<bool> extractJsonBool(std::string_view json, std::string_view key) {
            if (auto str = extractJsonString(json, key)) {
                return *str == "true" || *str == "1";
            }
            return std::nullopt;
        }

        static std::vector<int> parseCommaSeparatedInts(std::string_view str) {
            std::vector<int> result;
            std::string p_str{str};
            std::stringstream ss(p_str);
            std::string item;

            while (std::getline(ss, item, ',')) {
                try {
                    result.push_back(std::stoi(item));
                } catch (...) {
                    // 忽略解析错误
                }
            }
            return result;
        }

        static bool isPrometheusMetrics(std::string_view text) {
            return text.find("vllm_") != std::string_view::npos &&
                   text.find('\n') != std::string_view::npos;
        }

        static LoadMetrics parsePrometheusMetrics(std::string_view metrics_text) {
            LoadMetrics metrics;
            std::string p_str{metrics_text};
            std::istringstream stream(p_str);
            std::string line;

            while (std::getline(stream, line)) {
                if (line.empty() || line[0] == '#') continue;

                if (line.find("vllm_gpu_utilization") == 0) {
                    metrics.gpu_utilization = extractPrometheusValue(line) / 100.0;
                } else if (line.find("vllm_cpu_utilization") == 0) {
                    metrics.cpu_utilization = extractPrometheusValue(line) / 100.0;
                }
                // ... 其他指标解析
            }
            return metrics;
        }

        static LoadMetrics parseJsonMetrics(std::string_view json) {
            LoadMetrics metrics;
            // JSON格式解析实现
            return metrics;
        }

        static double extractPrometheusValue(const std::string& metric_line) {
            size_t space_pos = metric_line.find_last_of(' ');
            if (space_pos != std::string::npos && space_pos + 1 < metric_line.length()) {
                try {
                    return std::stod(metric_line.substr(space_pos + 1));
                } catch (...) {}
            }
            return 0.0;
        }
    };

    // ============ 自动注册触发 ============
    namespace {
        [[maybe_unused]] mooncake::AutoRegisterProxy<mooncake::VLLMEndpointAdapter> vllm_adapter_auto_registrar;
    }

} // namespace mooncake
```