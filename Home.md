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