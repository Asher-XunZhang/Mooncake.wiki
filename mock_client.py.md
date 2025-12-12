```python
import time
import sys
from mooncake.store import MooncakeDistributedStore, ReplicateConfig

def run_mock_client():
    # 1. Create store instance
    store = MooncakeDistributedStore()

    print("Starting Mock Client...")

    # 2. Setup connects to the Master and registers this client.
    store.setup(
        "localhost:10001",       # local_server_name
        "http://localhost:8080/metadata", # metadata_server
        512*1024*1024,      # segment_size: 512MB
        128*1024*1024,        # buffer_size: 128MB
        "tcp",                   # transport_type
        "",                      # device_name
        "localhost:50051"        # master_server
    )

    print("Mock Client Registered successfully!")
    print("Client Name: localhost")
    print("Segment Size: 512MB")

    # 3. Put some test data
    config = ReplicateConfig()
    config.replica_num = 1

    key = "copy_move_test_key"
    value = b"Test data for copy/move operations"
    
    result = store.put(key, value, config)
    print(f"\nPut '{key}': result = {result}")

    # 6. Keep the client alive
    try:
        print("\nClient running. Press Ctrl+C to stop...")
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print("\nStopping Mock Client...")
        store.close()

if __name__ == "__main__":
    run_mock_client()
```