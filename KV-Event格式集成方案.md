# KV Event格式集成方案

## 背景：Cache-Aware Scheduler

在以往的传统路由中，仅对Cache-Aware采用了模糊处理策略，即假设目标节点会一直存有已下发的请求所计算出来的KV Cache。而传统路由中的Cache-Aware scheduler有两个非常明显痛点：

- **显存有限**：导致Cache的驱逐是非常高频的事，在生产环境下的准确性低
- **外接池化为分布式存储**：如Mooncake为分布式存储，则对单个KV Cache来说，它的计算单元并不一定为存储单元

## 进展：引入`KV Event`机制

- **KV Event 定义**：LLM 推理过程中，与 KV Cache 操作相关的结构化事件记录，主要包括Store、Eviction。可以用于跟踪缓存状态变化，监控缓存效率、优化调度决策等。
- **KV Event 背景**：
  - 最早由NVIDIA Dynamo提出并合入至vllm社区：[RFC\][[KVBlocks and Metrics Publishing In Inference Frameworks](https://github.com/vllm-project/vllm/issues/16669#top)](https://github.com/vllm-project/vllm/issues/16669#top)，[PR\][[add support for kv event publishing](https://github.com/vllm-project/vllm/pull/16750)](https://github.com/vllm-project/vllm/pull/16750)，以及Dynamo社区：[PR\][[add KV Event Publishing to vLLM v1](https://github.com/ai-dynamo/dynamo/pull/1181)](https://github.com/ai-dynamo/dynamo/pull/1181)
  - vllm社区中展开了关于kv event api的标准的讨论：[[KV-Cache Interoperability API Standardization](https://github.com/vllm-project/vllm/issues/20492)](https://github.com/vllm-project/vllm/issues/20492)
  - sglang社区紧随其后: [[Add KV events publishing](https://github.com/sgl-project/sglang/pull/6098)](https://github.com/sgl-project/sglang/pull/6098)
  - llm-d也基于kv-event实现了indexer：[[vLLM GPU KV-Cache Based Indexing](https://github.com/llm-d/llm-d-kv-cache/issues/36)](https://github.com/llm-d/llm-d-kv-cache/issues/36)
  - LMcache 支持了 kv event发布：[[Add KV event generation](https://github.com/LMCache/LMCache/pull/1959)](https://github.com/LMCache/LMCache/pull/1959)、[[Add KV events to KV Connectors](https://github.com/vllm-project/vllm/pull/28309)](https://github.com/vllm-project/vllm/pull/28309)



## 分析：Mooncake与推理引擎侧的KV Cache整合

- **分布式存储**：需要汇报的信息为mooncake的数据面信息，即所需的`kv cache`所有副本所在的全局位置
- **信息**：由于当前indexer需要整合mooncake和推理引擎侧，但：
  - 推理引擎上报的KVEvent不包含除了推理引擎本身计算出来的数据以外的其它信息（即`mooncake_key`），所以indexer需要一个索引，即block_hash
  - mooncake本身接口调用以及实际数据面，并不传递和存储除了`kv cache`外的其它信息



## 解决：处理额外信息

由于KV Cache发生的所有行为包含：`Store`(存储/创建/产生)、`Remove`(删除)，在Mooncake中还有新增的`Move`(迁移)、`Copy`(冷热数据机制下的拷贝行为)，故可以简单统一为：`Update`(其它变更行为)，再将`Remove All`事件单独拆出(减少数据传输情况)

对于整合，可以发现indexer中的数据结构需要全局唯一key来进行查询，而推理引擎侧提供的为`block_hash`，mooncake提供的为`mooncake_key`，

**核心设计**：对于同一个`KV Cache`来说，其它`KV Event`一定发生在存储行为之后，即单独再拆出`Store`事件。所以仅需在第一次产生新的`KV Cache`时，向`indexer`汇报额外信息

而考虑不同的上报主体，则可以设计出以下两种方案：

### 方案一. mooncake 上报（当前PR实现方案）

```mermaid
sequenceDiagram
    participant 推理引擎 as 推理引擎
    participant Mooncake as Mooncake (KV Event Publisher)
    participant Indexer as Indexer

    Note over 推理引擎, Mooncake: 首次KV Cache存储事件
    推理引擎->>Mooncake: 1. put行为(透传block_hash)
    activate Mooncake
    Mooncake->>Indexer: 2. 上报KV Event (含block_hash与mooncake_key)
    deactivate Mooncake
    推理引擎->>Indexer: 3. 上报Prefix Cache的KV Event (含block_hash)
    activate Indexer
    Indexer->>Indexer: 4. 通过block_hash绑定mooncake_key
    deactivate Indexer

    Note over Mooncake, Indexer: 后续KV Event（如Remove/Move/Copy）
    Mooncake->>Indexer: 5. 直接通过mooncake_key上报事件
    activate Indexer
    Indexer->>Indexer: 6. 通过mooncake_key匹配并更新状态
    deactivate Indexer
```



- **流程**：
  - 在推理引擎侧调用mooncake的`put`行为时，透传如`block_hash`等一系列所需的字段，再由Mooncake中的`KV Event Publisher`进行透传
  - indexer中通过推理引擎侧和Mooncake侧双方上报的`block_hash`进行统一整合，并绑定`mooncake_key`到它对应的`block_hash`中
  - 对于同一个`KV Cache`在Mooncake中的所有其它后继`KV Event`直接根据`mooncake key`在indexer中进行匹配即可
- **优势**：
  - **逻辑简单，不依赖其它组件**：所有与Mooncake相关的数据均由Mooncake的`KV Event Publisher`上报，后继维护仅需在推理引擎中的接口调用处和`Mooncake`仓内完成
- **劣势**：
  - **暴露给python的大量api需增加一个可选参数**：mooncake侧所有有关`put`行为的api都需要从client->master逐层修改
  - **通信开销增加**：需传递额外信息给mooncake，增加了通信开销

### 方案二 connecter 上报

> 参考[[Add KV events to KV Connectors](https://github.com/vllm-project/vllm/pull/28309)](https://github.com/vllm-project/vllm/pull/28309)中的思路

- **流程**：
  - 添加`mooncake kv event`，在原来的`kv event`的基础上增加一个用于标记`mooncake key`的字段（通过继承）
  - 在触发`mooncake`的`put`行为时，通过`connector`直接上报额外信息，并在`indexer`中通过`block hash`整合
  - 对于同一个`KV Cache`在Mooncake中的所有`KV Event`直接根据`mooncake key`在indexer中进行匹配即可
- **优势**：
  - **无需更改api**：无需对当前mooncake暴露的Python api进行更改
  - **不引入额外通信开销**：无需传递额外信息给mooncake，减少通信开销
- **劣势**：
  - **强依赖推理引擎侧的上报机制**：额外信息由推理引擎上报，稳定性强依赖于推理引擎`kv event`上报机制和mooncake的`kv event`上报机制协同工作