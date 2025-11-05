Welcome to the Mooncake wiki!


```c++
// mooncake_store_communication_layer.h
#pragma once
#include "key_distribution.h"
#include "cache_operation_result.h"
#include <grpcpp/grpcpp.h>

class MooncakeStoreCommunicationLayer {
private:
    std::shared_ptr<grpc::Channel> channel_;
    std::unique_ptr<MooncakeStore::Stub> stub_;
    std::chrono::milliseconds timeout_;
    RetryPolicy retry_policy_;
    
    // 连接池和性能优化
    std::shared_ptr<ConnectionPool> connection_pool_;
    std::shared_ptr<RequestBatcher> request_batcher_;

public:
    MooncakeStoreCommunicationLayer(const std::string& server_address,
                                   std::chrono::milliseconds timeout = std::chrono::seconds(30));
    
    // 批量查询键分布
    std::vector<KeyDistribution> batchGetKeyDistribution(
        const std::vector<std::string>& physical_keys,
        const std::string& target_node = "");
    
    // 单个键查询（兼容性接口）
    KeyDistribution getKeyDistribution(const std::string& physical_key,
                                      const std::string& target_node = "");
    
    // 缓存操作
    CacheOperationResult putCache(const std::string& key, 
                                 const std::vector<uint8_t>& data,
                                 std::chrono::seconds ttl = std::chrono::hours(24));
    
    CacheOperationResult getCache(const std::string& key);
    
    CacheOperationResult deleteCache(const std::string& key);
    
    // 集群管理操作
    ClusterInfo getClusterInfo();
    bool migrateCache(const std::string& source_key, const std::string& target_node);
    
    // 连接管理
    bool isConnected() const;
    void reconnect();
    void setTimeout(std::chrono::milliseconds timeout);
    
    // 性能统计
    CommunicationStats getCommunicationStats() const;

private:
    grpc::Status executeWithRetry(std::function<grpc::Status()> operation);
    std::vector<KeyDistribution> processBatchResponse(const BatchDistributionResponse& response);
    void updatePerformanceMetrics(const grpc::Status& status, std::chrono::milliseconds duration);
};
```

```c++
// request_handler.h
#pragma once
#include "user_request.h"
#include "cache_hit_distribution_collector.h"

class RequestHandler {
private:
    std::unique_ptr<MessageQueue> message_queue_;
    std::shared_ptr<CacheHitDistributionCollector> cache_collector_;
    std::shared_ptr<LoadMetricsCollector> load_collector_;

public:
    RequestHandler(std::shared_ptr<CacheHitDistributionCollector> collector,
                   std::shared_ptr<LoadMetricsCollector> load_collector);
    
    // 处理传入的用户请求
    void handleRequest(const UserRequest& request);
    
    // 批量处理请求
    void handleBatchRequests(const std::vector<UserRequest>& requests);
    
    // 获取处理状态
    RequestStatus getStatus(const std::string& request_id) const;
    
private:
    void parseAndValidateRequest(const UserRequest& request);
    void triggerLoadMetricsCollection();
};
```


```c++
//api_endpoint_adapter.h
#pragma once
#include "tokenization_result.h"
#include "node_metrics.h"
#include <vector>

class APIEndpointAdapter {
public:
    virtual ~APIEndpointAdapter() = default;
    
    // Tokenization接口
    virtual TokenizationResult tokenize(const std::string& prompt) = 0;
    virtual std::vector<TokenizationResult> tokenizeBatch(const std::vector<std::string>& prompts) = 0;
    
    // 指标收集接口
    virtual NodeMetrics getNodeMetrics(const std::string& endpoint_url) = 0;
    virtual std::unordered_map<std::string, NodeMetrics> getClusterMetrics() = 0;
    
    // 健康检查
    virtual bool healthCheck(const std::string& endpoint_url) = 0;
    virtual std::unordered_map<std::string, bool> healthCheckCluster() = 0;
    
    // 引擎特定配置获取
    virtual EngineConfig getEngineConfig(const std::string& endpoint_url) = 0;
    
    // 适配器标识
    virtual std::string getAdapterType() const = 0;
    virtual std::string getSupportedEngine() const = 0;
    
    // 性能统计
    virtual AdapterPerformanceStats getPerformanceStats() const = 0;
    
    // 连接管理
    virtual void setConnectionTimeout(std::chrono::milliseconds timeout) = 0;
    virtual void setRetryPolicy(const RetryPolicy& policy) = 0;
};

// 工厂类
class APIEndpointAdapterFactory {
public:
    static std::unique_ptr<APIEndpointAdapter> createAdapter(
        const std::string& engine_type,
        const AdapterConfig& config);
    
    static std::vector<std::string> getSupportedEngines();
};
```

```c++
// cache_hit_distribution_collector.h
#pragma once
#include "logical_key_generator.h"
#include "physical_key_generator.h"
#include "api_endpoint_adapter.h"
#include "mooncake_store_client.h"
#include "node_registry.h"

struct NodeHitRate {
    std::string node_id;
    int rank_id;
    double hit_rate;
    double load_adjusted_score;
    std::vector<PNodeInfo> candidate_nodes;
};

class CacheHitDistributionCollector {
private:
    std::shared_ptr<APIEndpointAdapter> endpoint_adapter_;
    std::shared_ptr<PhysicalKeyGeneratorFactory> key_generator_factory_;
    std::shared_ptr<MooncakeStoreClient> mooncake_client_;
    std::shared_ptr<NodeRegistry> node_registry_;
    
    // 性能优化组件
    std::shared_ptr<BloomFilterCache> bloom_filter_;
    std::shared_ptr<BatchQueryOptimizer> batch_optimizer_;
    std::shared_ptr<LocalResultCache> local_cache_;

public:
    CacheHitDistributionCollector(
        std::shared_ptr<APIEndpointAdapter> adapter,
        std::shared_ptr<PhysicalKeyGeneratorFactory> factory,
        std::shared_ptr<MooncakeStoreClient> client,
        std::shared_ptr<NodeRegistry> registry);
    
    // 核心方法：计算请求在所有候选节点上的缓存命中率分布
    std::vector<NodeHitRate> calculateHitDistribution(const UserRequest& request);
    
    // 批量计算多个请求的命中率分布
    std::unordered_map<std::string, std::vector<NodeHitRate>> 
    calculateBatchHitDistribution(const std::vector<UserRequest>& requests);
    
    // 获取详细的分布信息（用于监控和调试）
    CacheDistributionDetails getDetailedDistribution(const std::string& request_id) const;

private:
    LogicalCacheKey generateLogicalKey(const UserRequest& request);
    std::vector<std::string> generatePhysicalKeys(const LogicalCacheKey& logical_key, 
                                                 const PNodeInfo& target_node);
    double calculateNodeHitRate(const std::vector<std::string>& physical_keys, 
                               const std::string& node_id);
    std::vector<PNodeInfo> getCandidateNodes(const UserRequest& request);
};
```

```c++
// cost_score_calculator.h
#pragma once
#include "node_hit_rate.h"
#include "node_metrics.h"
#include "dynamic_weight_manager.h"

struct CostScore {
    std::string node_id;
    double final_score;
    double cache_hit_component;
    double load_penalty_component;
    double slo_adherence_score;
    std::string scoring_strategy_used;
};

class CostScoreCalculator {
private:
    std::shared_ptr<DynamicWeightManager> weight_manager_;
    std::unordered_map<std::string, double> strategy_weights_;
    
    // 不同的成本计算策略
    std::unique_ptr<CacheAwareScoringStrategy> cache_strategy_;
    std::unique_ptr<LoadAwareScoringStrategy> load_strategy_;
    std::unique_ptr<SLOAwareScoringStrategy> slo_strategy_;

public:
    CostScoreCalculator(std::shared_ptr<DynamicWeightManager> weight_manager);
    
    // 计算节点的综合成本得分
    CostScore calculateNodeScore(const NodeHitRate& hit_rate, 
                                const NodeMetrics& metrics,
                                const SLORequirement& slo);
    
    // 批量计算多个节点的得分
    std::vector<CostScore> calculateBatchScores(
        const std::vector<NodeHitRate>& hit_rates,
        const std::unordered_map<std::string, NodeMetrics>& metrics,
        const SLORequirement& slo);
    
    // 应用动态权重调整
    void updateScoringWeights(const std::unordered_map<std::string, double>& new_weights);
    
    // 获取当前使用的权重配置
    ScoringWeights getCurrentWeights() const;

private:
    double calculateCacheComponent(const NodeHitRate& hit_rate);
    double calculateLoadComponent(const NodeMetrics& metrics);
    double calculateSLOComponent(const NodeMetrics& metrics, const SLORequirement& slo);
    double combineComponents(double cache_score, double load_penalty, double slo_score);
};
```

```c++
// dynamic_weight_manager.h
#pragma once
#include <unordered_map>
#include <atomic>

struct ScoringWeights {
    double cache_hit_weight{0.6};
    double load_penalty_weight{0.3};
    double slo_adherence_weight{0.1};
    double diversity_bonus_weight{0.05};
};

class DynamicWeightManager {
private:
    ScoringWeights current_weights_;
    mutable std::shared_mutex weights_mutex_;
    
    // 自适应调整策略
    std::unique_ptr<WeightAdaptationStrategy> adaptation_strategy_;
    std::chrono::steady_clock::time_point last_adaptation_time_;
    
    // 历史权重记录（用于回滚）
    std::vector<std::pair<std::chrono::steady_clock::time_point, ScoringWeights>> weight_history_;

public:
    DynamicWeightManager();
    
    // 获取当前权重配置
    ScoringWeights getCurrentWeights() const;
    
    // 动态调整权重基于系统状态
    void adaptWeightsBasedOnSystemState(const SystemMetrics& system_metrics);
    
    // 手动设置权重（用于测试或特定场景）
    void setWeights(const ScoringWeights& new_weights);
    
    // 回滚到之前的权重配置
    bool rollbackWeights(std::chrono::seconds time_back);
    
    // 注册权重变更回调
    void registerWeightChangeCallback(std::function<void(const ScoringWeights&)> callback);

private:
    bool shouldAdaptWeights(const SystemMetrics& metrics) const;
    ScoringWeights calculateAdaptedWeights(const SystemMetrics& metrics);
    void notifyWeightChange(const ScoringWeights& old_weights, const ScoringWeights& new_weights);
};
```

```c++
// load_metrics_collector.h
#pragma once
#include "node_metrics.h"
#include "api_endpoint_adapter.h"
#include <unordered_map>

class LoadMetricsCollector {
private:
    std::shared_ptr<APIEndpointAdapter> endpoint_adapter_;
    std::unordered_map<std::string, NodeMetrics> node_metrics_cache_;
    mutable std::shared_mutex cache_mutex_;
    std::chrono::seconds metrics_ttl_;
    
    // 负载计算算法
    std::unique_ptr<LoadCalculationStrategy> load_strategy_;

public:
    LoadMetricsCollector(std::shared_ptr<APIEndpointAdapter> adapter);
    
    // 收集所有可用节点的当前负载指标
    std::unordered_map<std::string, NodeMetrics> collectCurrentMetrics();
    
    // 获取特定节点的负载指标
    NodeMetrics getNodeMetrics(const std::string& node_id);
    
    // 获取节点负载评分（0-1，越高表示负载越重）
    double getNodeLoadScore(const std::string& node_id);
    
    // 触发异步指标收集
    void triggerAsyncCollection();
    
    // 注册指标更新回调
    void registerMetricsUpdateCallback(std::function<void(const std::string&, const NodeMetrics&)> callback);

private:
    NodeMetrics fetchNodeMetricsFromEndpoint(const std::string& node_endpoint);
    void updateMetricsCache(const std::string& node_id, const NodeMetrics& metrics);
    bool isMetricsExpired(const std::string& node_id) const;
};
```

```c++
// logical_key_generator.h
#pragma once
#include <string>
#include <vector>
#include <unordered_set>

class LogicalCacheKey {
private:
    std::string model_name_;
    int world_size_;
    std::string content_hash_;
    std::vector<std::string> chunk_hashes_;
    std::string prompt_fingerprint_; // 用于快速比较的指纹

public:
    LogicalCacheKey(const std::string& model_name, int world_size, 
                   const std::string& content_hash,
                   const std::vector<std::string>& chunk_hashes = {});
    
    // 访问器方法
    const std::string& getModelName() const { return model_name_; }
    int getWorldSize() const { return world_size_; }
    const std::string& getContentHash() const { return content_hash_; }
    const std::vector<std::string>& getChunkHashes() const { return chunk_hashes_; }
    
    // 键比较和哈希支持
    bool operator==(const LogicalCacheKey& other) const;
    bool operator<(const LogicalCacheKey& other) const;
    
    // 生成字符串表示（用于序列化）
    std::string toString() const;
    
    // 从字符串解析（反序列化）
    static LogicalCacheKey fromString(const std::string& key_str);
    
    // 生成指纹（用于快速比较）
    std::string generateFingerprint() const;

    // 哈希支持
    struct Hash {
        size_t operator()(const LogicalCacheKey& key) const;
    };
    
    // 工具方法
    bool isValid() const;
    size_t getEstimatedSize() const;
};

// 工厂函数
namespace LogicalCacheKeyFactory {
    LogicalCacheKey createFromPrompt(const std::string& prompt, 
                                   const std::string& model_name,
                                   int world_size = 1);
    LogicalCacheKey createFromTokens(const std::vector<int>& tokens,
                                   const std::string& model_name,
                                   int world_size = 1);
}
```

```c++
// physical_key_generator.h
#pragma once
#include "logical_cache_key.h"
#include <vector>
#include <type_traits>

// 前向声明引擎标签
struct VLLMTag;
struct SGLangTag;
struct TensorRTLLMTag;

// 模板基类
template<typename EngineTag>
class PhysicalKeyGenerator {
public:
    // 生成物理缓存键
    static std::vector<std::string> generatePhysicalKeys(
        const LogicalCacheKey& logical_key,
        int target_rank_id,
        const EngineConfig& config);
    
    // 批量生成（性能优化）
    static std::vector<std::string> generateBatchPhysicalKeys(
        const std::vector<LogicalCacheKey>& logical_keys,
        int target_rank_id,
        const EngineConfig& config);
    
    // 验证生成的键格式是否正确
    static bool validatePhysicalKey(const std::string& physical_key);
    
    // 从物理键解析出组件（用于调试和分析）
    static PhysicalKeyComponents parsePhysicalKey(const std::string& physical_key);
};

// 物理键组件结构（用于解析）
struct PhysicalKeyComponents {
    std::string model_name;
    int world_size;
    int rank_id;
    std::string content_hash;
    int layer_id; // 可选，取决于引擎
    std::string engine_specific_data;
    
    bool isValid() const;
    std::string toDebugString() const;
};
```

```c++
// types.h
#pragma once

namespace mooncake {

struct SLORequirement {
    double max_ttft_ms = 100.0;
    double max_tbt_ms = 50.0;
    int priority = 1;
};

struct TokenizationResult {
    std::vector<int> token_ids;
    std::string model_name;
};

struct NodeMetrics {
    double gpu_utilization = 0.0;
    uint32_t queue_depth = 0;
    uint64_t memory_used_bytes = 0;
    uint64_t memory_total_bytes = 0;
    double kv_cache_hit_rate = 0.0;
    int64_t last_update_time = 0;
};

// 缓存匹配请求，承载一次请求的完整上下文信息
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

}
```


```c++
// vllm_endpoint_adapter.h
#pragma once
#include "api_endpoint_adapter.h"
#include "vllm_engine_config.h"

class VLLMEndpointAdapter : public APIEndpointAdapter {
public:
    explicit VLLMEndpointAdapter(const std::string& endpoint_url);
    
    // APIEndpointAdapter接口实现
    TokenizationResult tokenize(const std::string& prompt) override;
    std::vector<TokenizationResult> tokenizeBatch(const std::vector<std::string>& prompts) override;
    
    NodeMetrics getNodeMetrics(const std::string& endpoint_url) override;
    std::unordered_map<std::string, NodeMetrics> getClusterMetrics() override;
    
    bool healthCheck(const std::string& endpoint_url) override;
    std::unordered_map<std::string, bool> healthCheckCluster() override;
    
    EngineConfig getEngineConfig(const std::string& endpoint_url) override;
    
    std::string getAdapterType() const override { return "vllm"; }
    std::string getSupportedEngine() const override { return "vllm"; }
    
    AdapterPerformanceStats getPerformanceStats() const override;

    // VLLM特定方法
    VLLMEngineConfig getVLLMConfig() const;
    void updateVLLMConfig(const VLLMEngineConfig& new_config);

private:
    TokenizationResult parseVLLMTokenizationResponse(const std::string& json_response) const;
    NodeMetrics parseVLLMMetricsResponse(const std::string& json_response) const;
    VLLMEngineConfig parseVLLMConfigResponse(const std::string& json_response) const;
    
    std::string buildTokenizationUrl(const std::string& endpoint) const;
    std::string buildMetricsUrl(const std::string& endpoint) const;
    std::string buildConfigUrl(const std::string& endpoint) const;

    std::string base_endpoint_;
    VLLMEngineConfig engine_config_;
    std::shared_ptr<HttpClient> http_client_;
    mutable std::mutex config_mutex_;
};
```

```c++
// vllm_logical_key_generator.h
#pragma once
#include "logical_cache_key.h"
#include "vllm_engine_config.h"

class VLLMLogicalKeyGenerator {
private:
    VLLMEngineConfig default_config_;
    std::shared_ptr<HashAlgorithm> hash_algorithm_;

public:
    explicit VLLMLogicalKeyGenerator(const VLLMEngineConfig& config = {});
    
    // VLLM特定的LogicalCacheKey生成
    LogicalCacheKey generateFromPrompt(const std::string& prompt, 
                                      const std::string& model_name);
    
    LogicalCacheKey generateFromTokens(const std::vector<int>& tokens,
                                      const std::string& model_name);
    
    // VLLM特定的分块策略
    std::vector<std::string> computeChunkHashes(const std::vector<int>& tokens) const;
    
    // 配置管理
    void updateConfig(const VLLMEngineConfig& new_config);
    VLLMEngineConfig getCurrentConfig() const;

private:
    std::string computeVLLMCompatibleHash(const std::vector<int>& tokens, 
                                        const std::string& parent_hash = "") const;
    size_t getOptimalBlockSize(const std::string& model_name) const;
};
```

```c++
// vllm_physical_key_generator.h
#pragma once
#include "physical_key_generator.h"
#include "vllm_engine_config.h"

template<>
class PhysicalKeyGenerator<VLLMTag> {
public:
    static std::vector<std::string> generatePhysicalKeys(
        const LogicalCacheKey& logical_key,
        int target_rank_id,
        const VLLMEngineConfig& config) {
        
        std::vector<std::string> physical_keys;
        
        // VLLM物理键格式: model@world_size@rank@chunk_hash@layer_id
        const auto& chunk_hashes = logical_key.getChunkHashes();
        if (chunk_hashes.empty()) {
            // 使用content_hash作为回退
            for (int layer_id = 0; layer_id < config.num_layers; ++layer_id) {
                physical_keys.push_back(
                    fmt::format("{}@{}@{}@{}@{}",
                        logical_key.getModelName(),
                        logical_key.getWorldSize(),
                        target_rank_id,
                        logical_key.getContentHash(),
                        layer_id
                    )
                );
            }
        } else {
            // 为每个chunk和layer生成键
            for (const auto& chunk_hash : chunk_hashes) {
                for (int layer_id = 0; layer_id < config.num_layers; ++layer_id) {
                    physical_keys.push_back(
                        fmt::format("{}@{}@{}@{}@{}",
                            logical_key.getModelName(),
                            logical_key.getWorldSize(),
                            target_rank_id,
                            chunk_hash,
                            layer_id
                        )
                    );
                }
            }
        }
        
        return physical_keys;
    }
    
    static bool validatePhysicalKey(const std::string& physical_key) {
        // 验证VLLM键格式: 应该包含5个部分用@分隔
        auto parts = splitString(physical_key, '@');
        return parts.size() == 5 && 
               !parts[0].empty() && // model_name
               isInteger(parts[1]) && // world_size
               isInteger(parts[2]) && // rank_id
               !parts[3].empty() && // content_hash
               isInteger(parts[4]);  // layer_id
    }
};
```