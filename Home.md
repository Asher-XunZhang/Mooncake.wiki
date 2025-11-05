Welcome to the Mooncake Conductor Wiki!


```mermaid
flowchart LR
Input["用户请求到达<br>包含Prompt与SLO"]
subgraph MooncakeConductor["Mooncake Conductor"]
    
    RequestHandler[消息队列&请求解析]
    
    subgraph CoreScheduleLogic[核心调度逻辑]
        CacheHitDistributionCollector[全局缓存命中分布收集器] ==> CostScoreCalculator[成本函数计算<br>动态权重与指标]
        LoadMetricsCollector[全局负载指标收集器] ==> CostScoreCalculator
        CostScoreCalculator ==> OtherStrategies["其它策略(如提前拒绝)"]
        OtherStrategies ==> FinalSelection["全局最优决策<br>选择最佳P/D对"]
        LoadMetricsCollector -->|提供指标数据| DynamicWeightManager[DynamicWeightManager]
        DynamicWeightManager -->|提供当前权重| CostScoreCalculator
    end
    
    RequestHandler -.->|触发| LoadMetricsCollector

    subgraph AbstractInterface[核心数据抽象与接口]
        LogicalCacheKey[LogicalCacheKey抽象]
        PhysicalKeyGenerator[PhysicalKeyGenerator<br>模板特化接口]
        APIEndpointAdapter[APIEndpointAdapter<br>用于指标收集]
    end
    
    RequestHandler ==>|传递请求| CacheHitDistributionCollector
    
    CacheHitDistributionCollector <-->|1.通过端点进行编码| APIEndpointAdapter
    CacheHitDistributionCollector -->|2.生成LogicalCacheKey| LogicalCacheKey
    LogicalCacheKey -->|3.模板特化生成物理Key| PhysicalKeyGenerator
    PhysicalKeyGenerator --> CacheHitDistributionCollector
    CacheHitDistributionCollector -->|4.批量查询| MooncakeStoreCommunicationLayer
    APIEndpointAdapter <-->|调用/获取节点指标| LoadMetricsCollector

    subgraph CommunicationLayer[MooncakeStore通信层]
        MooncakeStoreCommunicationLayer[基于gRPC的客户端<br>支持批量操作]
    end

    subgraph Implementation[实现模块]
        subgraph LogicalKeyImpl[LogicalCacheKey实现]
            VLLMLogicalKey[VLLM LogicalKey生成器]
            SGLangLogicalKey[SGLang LogicalKey生成器]
            OtherLogicalKey[其它引擎LogicalKey生成器]
        end

        subgraph PhysicalKeyImpl[PhysicalKeyGenerator模板特化]
            VLLMPhysicalKey[VLLM特化生成器]
            SGLangPhysicalKey[SGLang特化生成器]
            OtherPhysicalKey[其它引擎特化生成器]
        end
        
        subgraph AdapterImpl[端点适配器实现]
            vLLMEndpointAdapter[vLLM端点Adapter]
            SGLangEndpointAdapter[SGLang端点Adapter]
            otherEndpointAdapter[其它引擎端点Adapter]
        end
    end
    
    subgraph BackgroundProcess[独立后台进程]
        KVCacheBalanceScheduler[KVCache Balance Scheduler<br>热数据迁移策略]
    end
end

vLLMInstance[每个vLLM推理实例]
SGLangInstance[每个SGLang推理实例]
MooncakeStore[("MooncakeStore")]

Input ==> RequestHandler

LogicalCacheKey <-->|实现| VLLMLogicalKey & SGLangLogicalKey & OtherLogicalKey
PhysicalKeyGenerator <-->|模板特化| VLLMPhysicalKey & SGLangPhysicalKey & OtherPhysicalKey
APIEndpointAdapter <-->|实现| vLLMEndpointAdapter & SGLangEndpointAdapter & otherEndpointAdapter

vLLMEndpointAdapter <-->|调用端点| vLLMInstance
SGLangEndpointAdapter <-->|调用端点| SGLangInstance

MooncakeStoreCommunicationLayer -->|批量查询缓存| MooncakeStore
KVCacheBalanceScheduler -->|执行迁移| MooncakeStoreCommunicationLayer

FinalSelection ==> OutPut["执行决策<br>开始推理"]

style CoreScheduleLogic fill:#e1f5fe,stroke:#01579b
style AbstractInterface fill:#f3e5f5,stroke:#7b1fa2
style Implementation fill:#e8f5e9,stroke:#1b5e20
```