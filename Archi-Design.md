## 1. vLLM的事件机制源码分析

### 逻辑图

```mermaid
flowchart TD
    A[事件源<br>vLLM推理引擎] --> B[调用 publish方法]
    
    B --> C{发布者状态检查<br>self._running}
    C -->|已关闭| D[抛出RuntimeError]
    C -->|运行中| E[设置data_parallel_rank<br>如果为None]
    
    E --> F[事件批次入队<br>_event_queue.put]
    
    subgraph "后台线程 (_publisher_thread)<br>单线程处理确保ZeroMQ线程安全"
        G[线程循环运行<br>while self._running or queue not empty] --> H{检查重放请求<br>_replay.poll0}
        
        H -->|有请求| I[处理重放请求]
        I --> J{重放处理成功?}
        J -->|是| K[继续主流程]
        J -->|否| L[记录重放异常日志<br>继续主流程]
        
        H -->|无请求| M[尝试从队列取事件<br>_event_queue.gettimeout=0.1s]
        K --> M
        
        M -->|超时| G
        M -->|收到None| N[线程退出]
        M -->|收到事件| O[生成序列号 nextself._seq_gen<br>8字节大端序]
        
        O --> P[序列化事件<br>msgspec.msgpack.Encoder.encode]
        P --> Q[发送到ZeroMQ<br>_pub.send_multipart主题,序列号,载荷]
        Q --> R{发送成功?}
        R -->|是| S[存入重放缓冲区<br>_buffer.appendmaxlen=buffer_steps]
        R -->|否| T[记录异常日志<br>time.sleep0.1退避]
        S --> U[标记任务完成<br>_event_queue.task_done]
        U --> G
        T --> G
        L --> G
    end
    
    F --> M
    
    subgraph "关闭流程"
        V[调用shutdown] --> W[设置_running=False]
        W --> X[放入None哨兵值]
        X --> Y[等待队列清空<br>超时1秒]
        Y --> Z{超时?}
        Z -->|是| AA[记录警告日志]
        Z -->|否| AB[等待线程结束]
        AA --> AB
        AB --> AC[关闭ZMQ套接字linger=0]
    end
    
    style A fill:#e1f5fe
    style F fill:#fff3e0
    style G fill:#f3e5f5
    style Q fill:#e8f5e8
    style I fill:#ffebee
    style V fill:#ffcdd2
```

### 时序图

```mermaid
sequenceDiagram
    participant EventSource as 事件源
    participant MainThread as 发布者主线程
    participant Queue as 事件队列
    participant PubThread as 发布者后台线程
    participant Logger as 日志系统
    participant ZMQ as ZeroMQ套接字
    participant Subscriber as 订阅者

    Note over MainThread,PubThread: 初始化阶段
    MainThread->>MainThread: ZmqEventPublisher初始化
    MainThread->>MainThread: offset_endpoint_port端口偏移
    MainThread->>MainThread: 主题编码self._topic_bytes
    MainThread->>ZMQ: _socket_setup绑定/连接
    MainThread->>PubThread: 启动后台线程

    Note over EventSource,PubThread: 事件提交阶段
    EventSource->>MainThread: 调用publish(events)
    MainThread->>MainThread: 检查self._running
    alt 发布者已关闭
        MainThread->>EventSource: 抛出RuntimeError
    else 运行中
        MainThread->>MainThread: 设置data_parallel_rank(如果为None)
        MainThread->>Queue: _event_queue.put(events)
    end

    Note over PubThread,Subscriber: 后台线程处理阶段
    loop 持续运行直到shutdown
        PubThread->>PubThread: 检查_replay.poll(0)
        alt 有重放请求
            PubThread->>PubThread: _service_replay()
            alt 重放处理成功
                PubThread->>ZMQ: ROUTER发送client_id,b"",seq_bytes,payload
                ZMQ->>Subscriber: 转发重放事件
                PubThread->>ZMQ: 发送END_SEQ结束标记
            else 重放处理异常
                PubThread->>Logger: 记录重放异常日志
            end
        else 无重放请求
            PubThread->>Queue: _event_queue.get(timeout=0.1)
            alt 收到None
                PubThread->>PubThread: 退出线程
            else 收到事件
                PubThread->>PubThread: 生成序列号(8字节大端序)
                PubThread->>PubThread: 序列化(msgspec.msgpack.encode)
                PubThread->>ZMQ: _pub.send_multipart(self._topic_bytes,seq_bytes,payload)
                alt 发送成功
                    PubThread->>PubThread: 存入_buffer(大小限制)
                    PubThread->>Queue: task_done()
                    ZMQ->>Subscriber: 传输事件
                else 发送异常
                    PubThread->>Logger: 记录异常日志
                    PubThread->>PubThread: time.sleep(0.1)退避
                end
            end
        end
    end

    Note over MainThread,PubThread: 关闭阶段（严格按源码时序）
    MainThread->>MainThread: 调用shutdown()
    MainThread->>MainThread: 设置_running=False
    MainThread->>Queue: 放入None(哨兵值)
    loop 超时1秒等待队列清空
        MainThread->>Queue: 检查队列是否空
        alt 队列空
            MainThread->>MainThread: 退出等待
        else 队列非空
            MainThread->>MainThread: sleep(0.1)
        end
    end
    alt 超时后队列非空
        MainThread->>Logger: 记录警告日志
    end
    MainThread->>PubThread: 等待线程结束
    MainThread->>ZMQ: 关闭套接字(linger=0)
```

### 类图

```mermaid
classDiagram
    %% 事件数据结构类 - 修正msgspec配置参数表示
    class EventBatch {
        <<msgspec.Struct(array_like=true, omit_defaults=true, gc=false)>>
        +ts: float
        +events: list[Any]
        +data_parallel_rank: Optional[int] = None
    }

    class KVCacheEvent {
        <<msgspec.Struct(array_like=true, omit_defaults=true, gc=false, tag=true)>>
        # 设计为抽象基类，但未显式继承ABC
    }

    class BlockStored {
        +block_hashes: list[int]
        +parent_block_hash: Optional[int]
        +token_ids: list[int]
        +block_size: int
        +lora_id: Optional[int]
    }

    class BlockRemoved {
        +block_hashes: list[int]
    }

    class AllBlocksCleared {
        # 无额外字段
    }

    class KVEventBatch {
        +events: list[Union[BlockStored, BlockRemoved, AllBlocksCleared]
    }

    %% 发布者接口和实现类
    class EventPublisher {
        <<ABC>>
        # _data_parallel_rank: int
        +__init__(data_parallel_rank: int)
        +publish(events: EventBatch)*
        +shutdown()*
    }

    class NullEventPublisher {
        +publish(events)
        +shutdown()
    }

    class ZmqEventPublisher {
        <<单线程设计确保ZeroMQ线程安全<br>Context线程安全，Socket非线程安全>>
        
        # SHUTDOWN_TIMEOUT: float = 1.0
        # END_SEQ: bytes
        # _event_queue: Queue[Optional[EventBatch]]
        # _buffer: deque[tuple[int, bytes]]
        # _ctx: zmq.Context
        # _pub: Optional[zmq.Socket]
        # _replay: Optional[zmq.Socket]
        # _dp_rank: int
        # _endpoint: str
        # _replay_endpoint: Optional[str]
        # _hwm: int
        # _seq_gen: iterator
        # _topic_bytes: bytes
        # _running: bool
        # _thread: threading.Thread
        
        +__init__(data_parallel_rank, endpoint, replay_endpoint, buffer_steps, hwm, max_queue_size, topic)
        +publish(events: EventBatch)
        +shutdown()
        -_socket_setup()
        -_publisher_thread()
        -_service_replay()
        +offset_endpoint_port(endpoint, data_parallel_rank)
    }

    %% 工厂类 - 修正类变量标记
    class EventPublisherFactory {
        <<Class>>
        #_registry: dict[str, Callable[..., EventPublisher]]
        +register_publisher(name: str, ctor: Callable[..., EventPublisher])
        +create(config: Optional[KVEventsConfig], data_parallel_rank: int = 0)
    }

    %% 配置类（外部引用）
    class KVEventsConfig {
        <<dataclass>>
        # 配置参数字段
    }

    %% 继承关系
    KVCacheEvent <|-- BlockStored
    KVCacheEvent <|-- BlockRemoved
    KVCacheEvent <|-- AllBlocksCleared
    
    EventBatch <|-- KVEventBatch
    
    EventPublisher <|-- NullEventPublisher
    EventPublisher <|-- ZmqEventPublisher

    %% 修正依赖关系类型
    EventPublisher ..> EventBatch : 发布
    ZmqEventPublisher --> Queue : 包含
    ZmqEventPublisher --> deque : 包含
    ZmqEventPublisher --> zmq.Socket : 使用
    ZmqEventPublisher --> threading.Thread : 包含
    
    EventPublisherFactory ..> EventPublisher : 创建
    EventPublisherFactory ..> KVEventsConfig : 使用配置
    
    KVEventBatch ..> BlockStored : 类型依赖
    KVEventBatch ..> BlockRemoved : 类型依赖  
    KVEventBatch ..> AllBlocksCleared : 类型依赖

    %% 添加关键架构约束说明
    note for ZmqEventPublisher "关键架构约束：<br>- ZeroMQ Context线程安全<br>- Socket非线程安全<br>- 单线程设计确保正确性"
    note for EventPublisher "支持数据并行：<br>每个DP rank有独立实例<br>避免事件重复和混淆"
```

## 2. Mooncake-Store中的设计

#### 版本1.0

##### 参考vllm后的完全异步实现方案

```explaintext
1. 触发者：各种publish接口推送task，透传参数给task，由线程池中的Worker进行打包事件行为
2. 生产者: 线程池单Worker打包事件后推入FIFO缓冲队列
3. 消费者: ZMQ发送批次事件, 单线程从FIFO缓冲队列中取出当前全部事件（有最大限制）组成一个batch，并执行发送等行为
```

##### FIFO缓冲队列：ThreadSafeQueue
> 基于MPSC进行了优化，减少资源竞争
> 后继可替换为 `moodycamel::BlockingConcurrentQueue`
```c++
/**
 * @brief Thread-safe queue implementation with bounded capacity and shutdown
 * mechanism
 *
 * This template class provides a producer-consumer queue that can be safely
 * accessed from multiple threads. It supports both blocking and timeout-based
 * operations, and includes a shutdown mechanism to gracefully terminate waiting
 * threads.
 *
 * Optimized for MPSC (Multiple Producers, Single Consumer) scenarios with
 * atomic size tracking to reduce lock contention.
 *
 * @note Type T must be nothrow move constructible or copy constructible
 *       for exception safety in batch operations.
 *
 * @tparam T Type of elements stored in the queue
 */
template <typename T>
class ThreadSafeQueue;
```

##### 消息结构体设计

###### 事件结构体设计

考虑到最小化改动Mooncake-Store的控制面中会存储的数据，即当前会被记录在池中的数据为：


```C++
BlockStoreEvent {
    "BlockStoreEvent", // 事件类型标识符，字符串类型
    
    // 以下字段会存储到分布式池的管理面中;;
    std::string mooncake_key,
	std::vector<std::string> addr_list, // std::vector<Replica::Descriptor> 中记录的每个副本的存储位置
	
	// 以下字段不会存储到分布式池的管理面中，仅在第一次存储时间发生上报时存在
	std::string model_name,  
	uint32_t block_size,
	std::string block_hash,
	std::string parent_block_hash,
	std::vector<uint32_t> token_id,
}

// 包含所有Mooncake系统内部的操作（副本添加/复制、删除、迁移），仅包含mooncake_key和全量副本位置信息
BlockUpdateEvent {
    "BlockUpdateEvent",
	mooncake_key,
	std::vector<std::string> addr_list,
}

// Mooncake中清除所有KVCache的事件
RemoveAllEvent {
	"RemoveAllEvent"
}
```

###### ZeroMQ消息格式

```explaintext
1. topic:    "mooncake"
2. 序列号部分: 8字节大端序整数 (和vllm中的事件格式一致)
3. payload部分:   MsgPack序列化后的事件批次
```

###### 事件批次格式

```c++
[
    170000000.123, // 第1元素：时间戳（double）
    [              // 第2元素：事件列表（数组）
        [event1_data], // 事件1
        [event2_data]  // 事件2
    ]
]
```

###### 事件格式样例

```c++
// BlockStoreEvent
[
    "BlockStoreEvent", // 事件类型标识符
    "key_12345",       // mooncake key
    [                  // 副本位置列表
        ["memory", "tcp://192.168.1.10:6000"],    // 内存类型位置
        ["disk", "/data/blocks/block_12345.bin"], // 磁盘类型位置
    ],
    "llama2-7b",       // 模型名称
    512,               // block size
    "0x41234125",      // 当前block hash
    "0x51512342",      // parent block hash
    [1,2,3,4,5]        // token id list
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

> 以上两个事件`BlockStoreEvent`和`BlockUpdateEvent`若按序接收到，则表示`key_12345`对应的磁盘副本已被清除
>
> - 事件核心设计理念: **每次操作都上报给定key的完整当前状态，而非增量变化**
>
> - **正确性**:
>
>   - 优势
>
>     - 状态自包含性：每个事件包含完整状态消除了对事件顺序的严格依赖
>
>     - 较强容错能力：即使部分事件丢失，下一次对同key的操作会自动修正最新完整状态
>     - 简化消费者逻辑：路由调度器无需维护复杂的状态机来应用增量变更
>     - 一致性保证：消费者看到的是系统当前真实状态，避免了中间不一致状态
>
>   - 潜在问题
>     - 时序窗口问题：极高并发场景下，仍可能收到乱序过期事件，当该过期事件被最后接收时，会导致路由调度器的数据错误
>
> - **性能**
>
>   - 优势
>
>     - **消费者处理效率**：路由调度器无需计算状态变更，O(1)复杂度更新
>     - **缓存友好**：完整状态避免了消费者侧复杂的缓存失效逻辑
>
>   - 劣势
>
>     - **网络带宽效率**：
>
>       - 每次更新传输完整副本列表（而非仅变化部分），如10副本的块添加1个新副本需传输11个描述符，而非仅1个
>
>       - 副本数量多（>50副本）时，频繁更新场景下增加网络开销
>
>     - **序列化/反序列化开销**：
>
>       ```c++
>       pk.pack_array(replicas.size());  // 此处存在O(n)序列化开销
>       for (const auto& replica : replicas) {
>           // 每个副本需多次pack操作
>       }
>       ```
>
>       - 大量副本时CPU开销明显，尤其在高频更新场景
>
>     - **队列压力**：
>
>       - 大事件占用更多队列空间

##### 消费者实现梳理

###### 逻辑流程梳理

**流程图**

```mermaid
graph TD
    A[发送线程开始] --> B[初始化ThreadResources]
    B --> C[setup_sockets绑定/连接]
    C --> D{while running}
    
    D --> E[检查重放请求]
    E --> F{有重放请求?}
    F -->|是| G[service_replay]
    F -->|否| H[pop_batch获取事件]
    
    G --> H
    
    H --> I{获取到事件?}
    I -->|否| D
    I -->|是| J[创建事件批次]
    
    J --> K[生成序列号]
    K --> L[序列化payload]
    L --> M[构建ZeroMQ消息]
    M --> N{尝试发送}
    
    N -->|成功| O[存入重放缓冲区]
    O --> P[设置promise为true]
    P --> D
    
    N -->|失败| Q[设置promise为false]
    Q --> R[记录失败统计]
    R --> D
    
    D -->|停止条件| S[线程结束]
```

###### 详细步骤

```markdown
发送线程主循环:
  1. 初始化阶段:
     - 创建ThreadResources (PUB+ROUTER套接字)
     - 调用setup_sockets绑定/连接
    
  2. 循环处理:
    A. 重放请求检查 (0ms poll):
       - 如果有重放请求 -> 调用service_replay
    
    B. 事件获取:
       - pop_batch(最大批次大小, 超时时间)
       - 如果超时或队列空 -> 继续循环
       - 获取到事件 -> 继续处理
    
    C. 批次准备:
       - 分离events和promises
       - 生成序列号 (resources.next_seq++)
       - 序列化事件批次
       - 更新统计
    
    D. ZeroMQ消息构建:
       消息帧结构:
        1. 主题帧 (可选)
        2. 序列号帧 (8字节, 网络字节序)
        3. 载荷帧 (序列化的事件批次)
    
    E. 发送尝试:
       - zmq::send_multipart(..., zmq::send_flags::dontwait)
       - 非阻塞发送
    
    F. 发送结果处理:
       成功:
         - 存入重放缓冲区
         - 设置所有promise为true
        
       失败:
         - 设置所有promise为false
         - 增加失败事件统计
         - 调用handle_error
```

###### 关键设计

1. **批量处理**：一次性处理多个事件，提高吞吐量
2. **非阻塞发送**：`dontwait`标志避免发送线程阻塞
3. **异步响应**：发送结果通过promise异步通知调用者
4. **顺序保证**：序列号递增，重放缓冲区保持顺序

##### 重放机制

```c++
// 配置重放端点
ZmqPublisherConfig config;
config.replay_endpoint = "tcp://*:19998";  // 启用重放服务

// 线程中创建ROUTER套接字
if (config.replay_endpoint) {
    replay_socket = std::make_unique<zmq::socket_t>(ctx, zmq::socket_type::router);
}
```

###### 重放机制工作流程

```mermaid
sequenceDiagram
    participant Client as 客户端
    participant Router as ROUTER套接字
    participant Buffer as 重放缓冲区
    participant Service as service_replay

    Client->>Router: 发送重放请求<br/>[客户端ID, 空帧, 起始序列号]
    Router->>Service: 接收请求(3帧)
    Service->>Buffer: 遍历缓冲区
    loop 发送匹配的事件
        Buffer->>Service: 获取事件(seq, payload)
        Service->>Router: 发送事件<br/>[客户端ID, 空帧, seq, payload]
        Router->>Client: 转发事件
    end
    Service->>Router: 发送结束标记<br/>[客户端ID, 空帧, END_SEQ, 空帧]
    Router->>Client: 转发结束标记
```

###### 重放协议细节

**请求格式**（3帧）：

1. **客户端ID**：ROUTER自动添加
2. **空帧**：ROUTER分隔帧
3. **起始序列号**：8字节，网络字节序

**响应格式**：

1. 成功事件：`[客户端ID, 空帧, 序列号, payload]`
2. 结束标记：`[客户端ID, 空帧, END_SEQ(0xFF...), 空帧]`

###### 重放机制的作用

```markdown
# 主要作用:
  1. 事件追溯:
     - 客户端可以获取历史事件
     - 支持从指定序列号开始重放
  
  2. 容错恢复:
     - 新客户端加入时可获取历史数据
     - 客户端崩溃恢复后重放错过的事件
  
  3. 调试监控:
     - 可重放特定时间段的事件
     - 便于问题分析和重现
  
  4. 数据一致性:
     - 确保所有客户端看到相同的事件顺序
     - 基于序列号的事件排序
# 场景示例：
- 新存储节点加入集群
  1. 连接到重放端点
  2. 请求从最新序列号开始重放
  3. 获取所有错过的存储操作事件
  4. 重建本地状态
```

###### 重放缓冲区管理

```c++
// 循环缓冲区，固定大小
if (resources.replay_buffer.size() >= config_.buffer_steps) {
    resources.replay_buffer.pop_front();  // 移除最旧的事件
}
resources.replay_buffer.emplace_back(seq, std::move(payload));
```

**特点**：

- ✅ 固定容量，避免内存无限增长
- ✅ FIFO策略，移除最旧事件
- ✅ 保持事件顺序
- ⚠️ 发送失败的事件也会存入缓冲区

##### 发送失败重试分析

###### **当前重试行为分析**

```c++
// 当前发送逻辑
try {
    zmq::send_multipart(*resources.pub_socket, messages, zmq::send_flags::dontwait);
    // 成功处理...
} catch (const zmq::error_t& e) {
    // 失败处理：
    // 1. 设置所有promise为false
    // 2. 记录失败统计
    // 3. ❌ 不重试，直接放弃
}
```

**当前问题**：

1. ❌ **无重试机制**：发送失败即放弃
2. ❌ **事件丢失**：失败的事件不会重新发送
3. ❌ **可靠性不足**：网络波动可能导致事件丢失

###### 重试策略权衡

```markdown
- 业务需求:
  - Mooncake存储操作事件必须可靠上报
  - 允许一定延迟，但不能丢失事件
  
- 性能考量:
  - 重试会增加延迟
  - 重试可能占用更多CPU和网络资源
  
- 实现复杂度:
  - 简单重试 vs 智能重试
  - 内存管理复杂度
```

###### TODO：可实现的重试方案

```c++
// 方案：带退避的有限重试
class ZmqEventPublisher {
private:
    struct RetryItem {
        uint64_t seq;
        msgpack::sbuffer payload;
        std::vector<std::shared_ptr<std::promise<bool>>> promises;
        int retry_count = 0;
        std::chrono::steady_clock::time_point first_fail_time;
    };
    
    std::deque<RetryItem> retry_queue_;
    mutable std::mutex retry_mutex_;
    std::atomic<bool> retry_thread_running_{false};
    std::jthread retry_thread_;
    
    // 配置
    struct {
        int max_retry_count = 3;
        std::chrono::milliseconds initial_retry_delay{100};
        std::chrono::milliseconds max_retry_delay{5000};
    } retry_config_;
};
```

```c++
// 1：在发送线程循环中添加重试处理
void ZmqEventPublisher::publisher_thread(std::stop_token stop_token) {
    while (running_ && !stop_token.stop_requested()) {
        try {
            // 1. 检查重放请求
            // 2. 处理重试队列
            process_retry_queue(resources);
            // 3. 处理新事件
            // ...
        } catch (const std::exception& e) {
            handle_error(e, "publisher_thread");
        }
        // ... 现有代码
    
        // 发送消息
        try {
            zmq::send_multipart(*resources.pub_socket, messages, zmq::send_flags::dontwait);

            // 成功处理...

        } catch (const zmq::error_t& e) {
            // 检查是否为临时错误
            if (should_retry(e) && retry_count < config_.max_send_retries) {
                // 放入重试队列
                add_to_retry_queue(seq, std::move(payload), promises, retry_count);

                // 不立即设置promise，等待重试结果
                LOG(WARNING) << "Send failed, queued for retry. seq=" << seq 
                            << ", retry=" << retry_count;
            } else {
                // 最终失败
                for (auto& promise : promises) {
                    promise->set_value(false);
                }
                failed_events_ += promises.size();
                LOG(ERROR) << "Send failed permanently. seq=" << seq;
            }
        }
    }
}

// 2：添加重试判断函数
bool ZmqEventPublisher::should_retry(const zmq::error_t& e) {
    // ZeroMQ错误码
    switch (e.num()) {
        case EAGAIN:      // 资源暂时不可用
        case EINTR:       // 操作被中断
        case ECONNREFUSED:// 连接被拒绝
        case ECONNRESET:  // 连接重置
            return true;
        case EINVAL:      // 无效参数
        case EFAULT:      // 无效指针
        case EMFILE:      // 文件描述符耗尽
        case ENOBUFS:     // 无缓冲区空间
        default:
            return false;
    }
}

// 3：简单的重试队列管理
void ZmqEventPublisher::add_to_retry_queue(
    uint64_t seq,
    msgpack::sbuffer payload,
    std::vector<std::shared_ptr<std::promise<bool>>> promises,
    int retry_count) {
    
    std::lock_guard lock(retry_mutex_);
    
    RetryItem item{
        .seq = seq,
        .payload = std::move(payload),
        .promises = std::move(promises),
        .retry_count = retry_count + 1,
        .first_fail_time = std::chrono::steady_clock::now()
    };
    
    retry_queue_.push_back(std::move(item));
}

// 4：在发送线程中处理重试
void ZmqEventPublisher::process_retry_queue(ThreadResources& resources) {
    std::lock_guard lock(retry_mutex_);
    
    if (retry_queue_.empty()) {
        return;
    }
    
    auto now = std::chrono::steady_clock::now();
    auto it = retry_queue_.begin();
    
    while (it != retry_queue_.end()) {
        // 计算退避时间
        auto delay = calculate_retry_delay(it->retry_count);
        auto next_retry_time = it->first_fail_time + delay;
        
        if (now >= next_retry_time) {
            // 尝试重试
            if (try_resend(*it, resources)) {
                // 重试成功，移除
                it = retry_queue_.erase(it);
            } else {
                // 重试失败
                if (it->retry_count >= config_.max_send_retries) {
                    // 超过最大重试次数，最终失败
                    for (auto& promise : it->promises) {
                        promise->set_value(false);
                    }
                    failed_events_ += it->promises.size();
                    it = retry_queue_.erase(it);
                } else {
                    ++it;
                }
            }
        } else {
            ++it;
        }
    }
}
```

```c++
// 添加到配置结构
struct ZmqPublisherConfig {
    // ... 现有配置
    
    // 发送重试配置
    int max_send_retries = 3;                     // 最大发送重试次数
    std::chrono::milliseconds retry_initial_delay{100};  // 初始重试延迟
    std::chrono::milliseconds retry_max_delay{5000};     // 最大重试延迟
    float retry_backoff_factor = 2.0f;           // 退避因子
};

// 添加到ZmqEventPublisher类
private:
    struct RetryItem {
        uint64_t seq;
        msgpack::sbuffer payload;
        std::vector<std::shared_ptr<std::promise<bool>>> promises;
        int retry_count = 0;
        std::chrono::steady_clock::time_point first_fail_time;
    };
    
    std::deque<RetryItem> retry_queue_;
    mutable std::mutex retry_mutex_;
    
    // 重试辅助函数
    bool should_retry(const zmq::error_t& e);
    void add_to_retry_queue(RetryItem item);
    void process_retry_queue(ThreadResources& resources);
    bool try_resend(RetryItem& item, ThreadResources& resources);
    std::chrono::milliseconds calculate_retry_delay(int retry_count);
```

###### 方案优势

```markdown
- 方案特点:
  - ✅ 最小修改: 主要在现有发送线程中添加逻辑
  - ✅ 性能平衡: 指数退避避免雪崩
  - ✅ 可靠性提升: 网络波动时可自动重试
  - ✅ 配置灵活: 可调整重试次数和延迟
  
- 重试策略:
  - 指数退避: delay = min(initial * backoff^retry, max_delay)
  - 有限重试: 避免无限重试占用资源
  - 错误分类: 只重试临时性错误
  
- 内存管理:
  - 重试队列有上限
  - 失败事件最终会被清理
  - 不会导致内存泄漏
```

#### 版本1.1

##### 类图关系

```mermaid
classDiagram
    %% 事件类层次
    class KVCacheEvent {
        <<interface>>
        +pack(msgpack::packer) void
        +type_tag() string_view
        +serialize() string
    }
    
    KVCacheEvent <|-- BlockStoreEvent
    KVCacheEvent <|-- BlockAddEvent
    KVCacheEvent <|-- BlockRemoveEvent
    KVCacheEvent <|-- BlockMoveEvent
    KVCacheEvent <|-- RemoveAllEvent
    
    %% 核心组件
    class EventProducer {
        +publish(EventType, args) future~bool~
        +publish_async(EventPtr) future~bool~
        +get_stats() Stats
    }
    
    class ZmqEventPublisher {
        +start() bool
        +stop() void
        +set_event_callback(callback) void
        +get_stats() Stats
    }
    
    class ThreadSafeQueue~T~ {
        +push(T) bool
        +pop() optional~T~
        +pop_batch(size, timeout) vector~T~
    }
    
    %% 外观类
    class EventSystem {
        +start() bool
        +stop() void
        +publish(EventType, args) future~bool~
        +publish_block_store(key, replicas, info) future~bool~
        +publish_block_add(key, replica) future~bool~
        +publish_block_remove(key, replica_id) future~bool~
        +publish_block_move(key, src, dst) future~bool~
        +publish_remove_all() future~bool~
        +get_system_stats() SystemStats
    }
    
    %% 配置类
    class EventSystemConfig {
        +endpoint: string
        +queue_capacity: size_t
        +max_batch_size: size_t
        +auto_start: bool
    }
    
    %% 统计类
    class EventProducer.Stats
    class ZmqEventPublisher.Stats
    class EventSystem.SystemStats
    
    %% 关系
    EventSystem --> EventSystemConfig : 使用
    EventSystem --> EventProducer : 包含
    EventSystem --> ZmqEventPublisher : 包含
    EventSystem --> ThreadSafeQueue~EventPtr~ : 包含
    
    EventProducer --> ThreadSafeQueue~EventPtr~ : 写入
    ZmqEventPublisher --> ThreadSafeQueue~EventPtr~ : 读取
    
    EventProducer.Stats <.. EventProducer : 返回
    ZmqEventPublisher.Stats <.. ZmqEventPublisher : 返回
    EventSystem.SystemStats <.. EventSystem : 返回
    
    KVCacheEvent --> EventProducer : 创建
```

##### 数据流与组件间交互

```mermaid
sequenceDiagram
    participant App as 应用程序
    participant ES as EventSystem
    participant EP as EventProducer
    participant TSQ as ThreadSafeQueue
    participant ZMQ as ZmqEventPublisher
    participant Network as ZeroMQ网络
    
    App->>ES: 1. publish_block_store(...)
    ES->>EP: 2. publish(...)
    EP->>KVCacheEvent: 3. 创建事件对象
    EP->>TSQ: 4. push(event)
    Note over TSQ: 事件缓冲队列
    ZMQ->>TSQ: 5. pop_batch()
    ZMQ->>ZMQ: 6. 批量处理
    ZMQ->>Network: 7. ZeroMQ发送
    Network-->>ZMQ: 8. 发送确认
    ZMQ-->>ES: 9. 更新统计
    ES-->>App: 10. 返回future
    
    Note over App,Network: 异步处理流程
```

##### 使用示例

``` c++
// 基本使用
#include "event_system.hpp"

int main() {
    // 1. 创建事件系统（使用默认配置）
    std::unique_ptr<mooncake::EventSystem> event_system_ptr;
    
    // 2. 发布块存储事件
    mooncake::StoreEventInfo info = {
        .model_name = "llama-7b",
        .block_size = 4096,
        .block_hash = "0xABCD1234"
    };
    
    std::vector<mooncake::ReplicaDescriptor> replicas = {
        ...
    };
    
    auto future = event_system_ptr->publish<Block_Store_Event>("block_key_001", replicas, info); // 完全异步
    
    // 3. 等待结果
    if (future.get()) {
        std::cout << "Event published successfully" << std::endl;
    }
    
    return 0;
}
```



##### 架构对比分析

| 维度         | 1.0架构  | 1.1架构  | 优势                             |
| ------------ | -------- | -------- | -------------------------------- |
| **单一职责** | 混合职责 | 清晰分离 | ✅ 符合SOLID原则                  |
| **扩展性**   | 中等     | 优秀     | ✅ 易于添加新事件类型             |
| **测试性**   | 困难     | 容易     | ✅ 可独立测试工厂、生产者和消费者 |
| **复杂度**   | 中等     | 中等偏高 | ⚠️ 增加接口，但更清晰             |
| **向后兼容** | 是       | 需要适配 | ⚠️ 但适配简单                     |
| **使用便利** | 优秀     | 优秀     | ✅ 主逻辑接口不变                 |
| **维护性**   | 中等     | 优秀     | ✅ 职责分离，便于维护             |

