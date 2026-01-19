Welcome to the Mooncake Conductor Wiki!


```mermaid
flowchart LR
    Input["Request Arrives<br>Contains Prompt and SLO"]
    
    subgraph Proxy["Reverse Proxy Core"]
        direction TB
        RequestParser["Request Parser & Queue"]
        SchedulerRouter["Scheduler Router"]
        DynamicWeightManager["DynamicWeightManager"]
        DecisionEngine["Decision Engine"]
        
        RequestParser --> SchedulerRouter
        SchedulerRouter --> CacheAwareScheduler
        SchedulerRouter --> LoadBalanceScheduler
        SchedulerRouter --> OtherSchedulers["Other Schedulers"]
        
        CacheAwareScheduler -->|Metrics| DynamicWeightManager
        LoadBalanceScheduler -->|Metrics| DynamicWeightManager
        OtherSchedulers -->|Metrics| DynamicWeightManager
        
        DynamicWeightManager --> DecisionEngine
    end
    
    subgraph CacheAwareScheduler["Cache-Aware Scheduler (KVEventManager)"]
        direction LR
        KVEventController["KV Event Manager"]
        ZeroMQReceiver["ZeroMQ Subscriber<br>(Listens KVEvents)"]
        Indexer["Indexer<br>(RadixTree Data Structure)"]
        
        KVEventController -->|Get| ZeroMQReceiver
        KVEventController -->|Updates| Indexer
    end
    
    subgraph ExternalComponents["External Components"]
        direction TB
        subgraph vLLMInstances["vLLM Instances"]
            vLLMZMQPublisher["zmq Publisher"]
        end
        
        subgraph MooncakeStore["Mooncake Store"]
            MooncakeStoreZMQPublisher["zmq Publisher"]
        end
        
        ZeroMQReceiver -->|Subscribe KVEvents| vLLMZMQPublisher
        ZeroMQReceiver -->|Subscribe KVEvents| MooncakeStoreZMQPublisher
    end
    
    subgraph FinalDecision["Instance"]
        direction TB
        DecisionEngine --> vLLMInstances1["vLLM Instances 1"]
        DecisionEngine --> vLLMInstances2["vLLM Instances 2"]
    end
    
    Input --> RequestParser
    
    classDef proxy fill:#e3f2fd,stroke:#1e88e5
    classDef scheduler fill:#e8f5e8,stroke:#43a047
    classDef external fill:#fff8e1,stroke:#ffa000
    
    class Proxy proxy
    class CacheAwareScheduler,LoadBalanceScheduler,OtherSchedulers scheduler
    class ExternalComponents external
```


```mermaid
flowchart TD
	MasterService --> B{enable_kv_event_publish?}
    B -->|是/初始化| KVEventSystem
    B -->|否| 跳过事件发布
    
    KVEventSystem --> C[配置验证]
    C -->|初始化| KVEventQueue
    C -->|初始化| KVEventProducer
    C -->|初始化| KVEventConsumer
    
    subgraph 事件触发
        PutEnd --> BlockStoreEvent
        PutEnd_PutRevoke[PutEnd/PutRevoke] --> BlockUpdateEvent
        RemoveAll --> RemoveAllEvent
        BatchReplicaClear --> BlockUpdateEvent
        ClearInvalidHandles --> BlockUpdateEvent
    end
    
    MasterService --> 事件触发
    
    BlockStoreEvent --> KVEventSystem
    BlockUpdateEvent --> KVEventSystem
    RemoveAllEvent --> KVEventSystem
    
    subgraph KVEventProducer
        事件创建
        subgraph 线程池异步处理
        	入队
        	重试机制
        	
        	入队 --> 重试机制
        	重试机制 --> 入队
        end
        事件创建 --> 线程池异步处理
    end
    
    subgraph KVEventConsumer
    	事件回放处理
        批量事件
        消息序列化
        subgraph 网络传输
        	ZeroMQ智能绑定
            N[ZeroMQ PUB]
            O[事件回放通道]
            P[外部订阅者]
            Q[新订阅者]
        end
    end
    
    KVEventSystem --> KVEventProducer
    KVEventProducer -->|异步入队| KVEventQueue
    KVEventConsumer -->|批量消费| KVEventQueue

    批量事件 --> 消息序列化
    消息序列化 --> N
    N --> P
    
    事件回放处理 --> O
    O --> Q
```