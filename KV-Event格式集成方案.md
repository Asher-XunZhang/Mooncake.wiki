## 动机：解决信息不连续问题
目前系统存在独立的KV缓存孤岛：推理引擎在本地管理缓存，而如Mooncake等分布式存储系统在远程管理。这导致：
- 调度器无法准确识别缓存位置，造成资源浪费。
- 系统无法全局优化缓存利用率。
- 缺乏完整的视图用于调试和分析。

> 相关RFC：
> - https://github.com/kvcache-ai/Mooncake/issues/1403
> - https://github.com/kvcache-ai/Mooncake/issues/977
>
> 相关PR：
> - https://github.com/kvcache-ai/Mooncake/pull/1251
> - https://github.com/kvcache-ai/Mooncake/pull/1248

## 目标：建立全局缓存视图
本解决方案旨在：
- 构建统一索引，连接推理侧的`block_hash`与存储侧的`mooncake_key`。
- 为调度器提供准确的缓存位置信息。
- 支持未来的优化特性（如预取和智能副本放置）。
- 保持组件间解耦，确保系统可维护性。

## 背景：缓存感知调度器

传统路由对缓存感知性进行模糊处理，假设目标节点始终持有为调度请求计算的KV缓存。这导致两个痛点：

*   **显存有限**：导致缓存频繁被逐出，在生产环境中准确率低。
*   **分布式存储的外部池化**：在Mooncake等分布式存储系统中，KV缓存的计算单元和存储单元可能分离，且不一定唯一。

## 进展：引入`KV Event`机制

*   **KV Event定义**：在LLM推理过程中与KV缓存操作相关的结构化事件记录，主要包括存储和逐出。用于追踪缓存状态变更、监控效率及优化调度。
*   **KV Event背景**：
    *   由NVIDIA Dynamo提出并合入vllm社区：https://github.com/vllm-project/vllm/issues/16669#top, https://github.com/vllm-project/vllm/pull/16750, 以及Dynamo社区：https://github.com/ai-dynamo/dynamo/pull/1181
    *   vllm社区API标准化讨论：https://github.com/vllm-project/vllm/issues/20492
    *   sglang社区：https://github.com/sgl-project/sglang/pull/6098
    *   llm-d基于`KV Event`实现了`indexer`：https://github.com/llm-d/llm-d-kv-cache/issues/36
    *   LMcache支持`KV Event`发布：https://github.com/LMCache/LMCache/pull/1959, https://github.com/vllm-project/vllm/pull/28309

## 差异：Mooncake与推理引擎侧的KV缓存

*   **区别**：
    *   **Mooncake**：需要上报数据面信息，即`KV Cache`所有副本的全局位置。
    *   **推理引擎侧**：为Prefix Cache阶段生成`KV Event`，即节点本地信息及`tokenid`/`parent hash`/`dp rank`等数据。

*   **分析**：当前`indexer`需要整合两侧信息，但：
    *   推理引擎上报的KVEvent不包含`mooncake_key`。
    *   Mooncake接口**不传输或存储**`KV cache`之外的额外信息。
    *   indexer进行查询需要一个全局唯一键。
    *   推理引擎侧的唯 一键是`block_hash`，而Mooncake侧是`mooncake key`。
    *   `mooncake key`由`block hash`计算得出，因此依赖于它，反之则不成立。

*   **结论**：选择`block hash`作为`indexer`索引。

## 解决方案：处理额外信息

由于涉及KV缓存的所有行为包括：`Store`（存储/创建/产生）、`Remove`（删除），在Mooncake中还有额外的`Move`（迁移）和`Copy`（冷热数据机制下的复制行为），可以简化为：`Update`（其他变更行为）。另外分离出`Remove All`事件以减少数据传输。

**核心设计**：对于同一个`KV Cache`，其他事件必然在首次`Store`之后发生。因此，只需要在新的`KV Cache`首次创建时，将额外信息上报给`indexer`即可。

考虑到**不同的上报主体**，提出两种方案：

### 方案一. Mooncake上报：额外信息透传（当前PR实现方案）

```mermaid
sequenceDiagram
    participant Inference_Engine as 推理引擎
    participant Connector as 连接器
    participant Mooncake as Mooncake
    participant Indexer as 索引器

	Inference_Engine->>Indexer: 上报推理引擎KV Event（包含block hash）
    alt Mooncake 存储事件
        Inference_Engine->>Connector: 1. 触发Mooncake put操作
        Connector->>Mooncake: 2. 透传block hash等
        activate Mooncake
        Mooncake->>Indexer: 3. [PutEnd] 上报KV Event（mooncake key, replicas pos, block hash）
        deactivate Mooncake
        activate Indexer
        Indexer->>Indexer: 4. 通过block_hash绑定mooncake_key
        deactivate Indexer
    else Mooncake 其他事件
        Mooncake->>Indexer: 1. 直接通过mooncake_key上报事件
        activate Indexer
        Indexer->>Indexer: 2. 通过mooncake_key匹配并更新状态
        deactivate Indexer
    end
```

*   **流程**：
    *   当推理引擎触发Mooncake `put`时，透传`block hash`等信息。
    *   Mooncake的`KV Event Publisher`将信息发送给`indexer`。
    *   `indexer`根据双方上报的`block hash`整合信息，绑定`mooncake key`。
    *   同一`KV Cache`的后续事件，在`indexer`中直接通过`mooncake key`匹配。

*   **优点**：逻辑简单，与其他组件独立。维护仅需修改推理引擎接口和Mooncake仓库。

*   **缺点**：需为所有与Mooncake `put`相关的Python API增加可选参数，增加通信开销。

*   **Mooncake中的事件设计**：
    *   事件结构设计：

        ```cpp
        BlockStoreEvent {
            "BlockStoreEvent", // 事件类型标识符，字符串类型

            // 以下字段存储在分布式池管理平面
            std::string mooncake_key,
    	    std::vector<std::string> addr_list, // 记录在std::vector<Replica::Descriptor>中的各副本存储位置

    	    // 以下字段不存储在分布式池管理平面，仅在首次存储事件上报时存在
    	    std::string model_name,
    	    uint32_t block_size,
    	    std::string block_hash,
    	    std::string parent_block_hash,
    	    std::vector<uint32_t> token_id,
        }

        // 包含Mooncake系统内所有操作（副本添加/复制、删除、迁移），仅包含mooncake_key和完整副本位置信息。
        BlockUpdateEvent {
            "BlockUpdateEvent",
    	    mooncake_key,
    	    std::vector<std::string> addr_list,
        }

        // 清除Mooncake中所有KVCache的事件
        RemoveAllEvent {
    	    "RemoveAllEvent"
        }
        ```

    *   **示例**：

        ```cpp
        // BlockStoreEvent
        [
            "BlockStoreEvent", // 事件类型标识符
            "key_12345",       // mooncake key
            [                  // 副本位置列表
                ["memory", "tcp://192.168.1.10:6000"],    // 内存类型位置
                ["disk", "/data/blocks/block_12345.bin"], // 磁盘类型位置
            ],
            "llama2-7b",       // 模型名
            512,               // 块大小
            "0x41234125",      // 当前块哈希
            "0x51512342",      // 父块哈希
            [1,2,3,4,5]        // Token id列表
        ]

        // BlockUpdateEvent
        [
            "BlockUpdateEvent", // 事件类型标识符
            "key_12345",       // mooncake key
            [                  // 副本位置列表
                ["memory", "tcp://192.168.1.10:6000"],    // 内存类型位置
            ],
        ]

        // RemoveAllEvent
        [
            "RemoveAllEvent"
        ]
        ```

### 方案二. 连接器上报：分层异步传输

> 参考自 https://github.com/vllm-project/vllm/pull/28309 中的概念

```mermaid
sequenceDiagram
    participant Inference_Engine as 推理引擎
    participant Connector as 连接器
    participant Mooncake as Mooncake
    participant Indexer as 索引器

	Inference_Engine->>Indexer: 上报推理引擎KV Event（包含block hash）
	alt Mooncake 存储事件
        Inference_Engine->>Connector: 1. 触发Mooncake put操作（透传block hash & mooncake key）
        activate Connector
        Connector->>Indexer: 2. [PutStart] 上报扩展KV Event（包含block hash & mooncake key）
        activate Indexer
        Indexer->>Indexer: 3. 通过block hash整合信息，建立索引,<br>绑定(block hash, mooncake key)
        deactivate Indexer
        Connector->>Mooncake: 4. 传输mooncake key和KV Cache
        deactivate Connector
        activate Mooncake
        Mooncake->>Indexer: 5. [PutEnd] 上报KV Event（mooncake_key, replicas_pos）
        deactivate Mooncake

        activate Indexer
        Indexer->>Indexer: 6. 通过mooncake_key匹配事件
        deactivate Indexer
	else Mooncake 其他事件
        Mooncake->>Indexer: 1. 直接通过mooncake_key上报事件
        activate Indexer
        Indexer->>Indexer: 2. 通过mooncake_key匹配事件
        deactivate Indexer
    end
```

*   **流程**：
    *   增加一种`mooncake kv event`，其通过继承扩展原始`kv event`，添加一个字段标记`mooncake key`。
    *   触发Mooncake `put`操作时，`mooncake connector`直接将额外信息上报给`indexer`。
    *   `indexer`通过`block hash`整合信息，绑定`mooncake key`。
    *   所有后续事件（包括Mooncake的`PutEnd`和其他事件）都在`indexer`中使用`mooncake key`匹配。

*   **优点**：无需修改Mooncake的Python API，不引入额外通信开销。

*   **缺点**：高度依赖推理引擎和Mooncake事件上报机制的协同，对稳定性和一致性要求高。

*   **Mooncake中的事件设计**：
    *   事件结构设计：

        ```cpp
        // 包含Mooncake系统内所有操作（副本存储/创建/产生、添加/复制、删除、迁移），仅包含mooncake_key和完整副本位置信息。
        BlockUpdateEvent {
            "BlockUpdateEvent",
    	    mooncake_key,
    	    std::vector<std::string> addr_list,
        }

        // 清除Mooncake中所有KVCache的事件
        RemoveAllEvent {
    	    "RemoveAllEvent"
        }
        ```

    *   **示例**：

        ```cpp
        // BlockUpdateEvent
        [
            "BlockUpdateEvent", // 事件类型标识符
            "key_12345",       // mooncake key
            [                  // 副本位置列表
                ["memory", "tcp://192.168.1.10:6000"],    // 内存类型位置
            ],
        ]

        // RemoveAllEvent
        [
            "RemoveAllEvent"
        ]
        ```