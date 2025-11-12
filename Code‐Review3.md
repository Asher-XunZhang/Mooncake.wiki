```text
# 自动发现所有包含头文件的目录
file(GLOB_RECURSE ALL_HEADER_DIRS 
    LIST_DIRECTORIES true
    ${CMAKE_CURRENT_SOURCE_DIR}/include/*)

# 过滤出目录（非文件），并去重
set(INCLUDE_DIRS "")
foreach(dir ${ALL_HEADER_DIRS})
    if(IS_DIRECTORY ${dir})
        list(APPEND INCLUDE_DIRS ${dir})
    endif()
endforeach()
list(REMOVE_DUPLICATES INCLUDE_DIRS)

# 创建可执行文件
add_executable(mooncake_conductor ${CONDUCTOR_SOURCES})

# 添加所有包含目录
target_include_directories(mooncake_conductor PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/include
    ${INCLUDE_DIRS}
)
```

```c++
// mooncake_store_communication_layer.h
#pragma once

#include <memory>
#include <vector>
#include <string>

#include <ylt/coro_rpc/coro_rpc_client.hpp>
#include <ylt/coro_io/client_pool.hpp>
#include <ylt/util/tl/expected.hpp>

#include "rpc_types.h"

using ErrorCode = ::mooncake::ErrorCode;
using GetReplicaListResponse = ::mooncake::GetReplicaListResponse; 

namespace mooncake_conductor {

class MooncakeStoreCommunicationLayer {
public:

    explicit MooncakeStoreCommunicationLayer(const std::string& master_addr = "localhost:50051");
    ~MooncakeStoreCommunicationLayer();
    MooncakeStoreCommunicationLayer(const MooncakeStoreCommunicationLayer&) = delete;
    MooncakeStoreCommunicationLayer& operator=(const MooncakeStoreCommunicationLayer&) = delete;
    

    ErrorCode Connect(const std::string& master_addr);
    bool IsConnected() const { return connected_.load(); }
    tl::expected<bool, ErrorCode> HealthCheck();

    tl::expected<GetReplicaListResponse, ErrorCode> 
    GetReplicaList(const std::string& object_key);

    std::vector<tl::expected<GetReplicaListResponse, ErrorCode>> 
    BatchGetReplicaList(const std::vector<std::string>& object_keys);

private:
    tl::expected<void, ErrorCode> ServiceReady();
    
    std::string master_addr_;
    std::atomic<std::shared_ptr<coro_rpc_client>> client_;
    std::atomic<bool> connected_{false};
};

} // namespace mooncake_conductor
```

```c++
// mooncake_store_communication_layer.cpp
#include "mooncake_store_communication_layer.h"
#include <async_simple/coro/SyncAwait.h>


namespace mooncake_conductor {

MooncakeStoreCommunicationLayer::MooncakeStoreCommunicationLayer(const std::string& master_addr)
    : master_addr_(master_addr) {
    Connect(master_addr_);
}

MooncakeStoreCommunicationLayer::~MooncakeStoreCommunicationLayer() {
    auto current_client = client_.load();
    if (current_client && current_client->has_connected()) {
        current_client->close();
    }
}

ErrorCode MooncakeStoreCommunicationLayer::Connect(const std::string& master_addr) {
    auto old_client = client_.load();
    if (old_client && old_client->has_connected()) {
        auto test_result = ServiceReady();
        if (test_result.has_value()) {
            connected_ = true;
            return ErrorCode::OK;
        }
    }
    
    auto new_client = std::make_shared<coro_rpc::coro_rpc_client>();
    auto connect_result = async_simple::coro::syncAwait(new_client->connect(master_addr));
    
    if (!connect_result) {
        LOG(ERROR) << "Failed to connect to master: " << connect_result.error().msg;
        connected_ = false;
        return ErrorCode::RPC_FAIL;
    }
    

    auto service_result = ServiceReady();
    if (!service_result) {
        LOG(ERROR) << "Service not ready at " << master_addr;
        connected_ = false;
        return ErrorCode::SERVICE_UNAVAILABLE;
    }
    
    client_.store(new_client);
    connected_ = true;
    master_addr_ = master_addr;
    
    return ErrorCode::OK;
}


tl::expected<void, ErrorCode> MooncakeStoreCommunicationLayer::ServiceReady() {
    auto current_client = client_.load();
    if (!current_client || !current_client->has_connected()) {
        return tl::make_unexpected(ErrorCode::SERVICE_UNAVAILABLE);
    }
    
    try {
        auto res = async_simple::coro::syncAwait(
            current_client->send_request<&::mooncake::WrappedMasterService::ServiceReady>()
        );
        if (!res) {
            connected_ = false;
            return tl::make_unexpected(ErrorCode::RPC_FAIL);
        }
        auto result = async_simple::coro::syncAwait(std::move(res.value()));
        if (!result) {
            connected_ = false;
            return tl::make_unexpected(ErrorCode::RPC_FAIL);
        }
        return {};
    } catch (...) {
        connected_ = false;
        return tl::make_unexpected(ErrorCode::RPC_FAIL);
    }
}


tl::expected<bool, ErrorCode> MooncakeStoreCommunicationLayer::HealthCheck() {
    auto result = ServiceReady();
    if (!result) {
        return tl::make_unexpected(result.error());
    }
    return true;
}


tl::expected<GetReplicaListResponse, ErrorCode> 
MooncakeStoreCommunicationLayer::GetReplicaList(const std::string& object_key) {
    if (!connected_.load()) {
        return tl::make_unexpected(ErrorCode::SERVICE_UNAVAILABLE);
    }
    
    auto current_client = client_.load();
    if (!current_client || !current_client->has_connected()) {
        connected_ = false;
        return tl::make_unexpected(ErrorCode::SERVICE_UNAVAILABLE);
    }
    
    try {
        auto res = async_simple::coro::syncAwait(
            current_client->send_request<&::mooncake::WrappedMasterService::GetReplicaList>(object_key)
        );
        if (!res) {
            connected_ = false;
            return tl::make_unexpected(ErrorCode::RPC_FAIL);
        }
        auto result = async_simple::coro::syncAwait(std::move(res.value()));
        if (!result) {
            connected_ = false;
            return tl::make_unexpected(ErrorCode::RPC_FAIL);
        }
        return result->result();
    } catch (...) {
        connected_ = false;
        return tl::make_unexpected(ErrorCode::RPC_FAIL);
    }
}

std::vector<tl::expected<GetReplicaListResponse, ErrorCode>> 
MooncakeStoreCommunicationLayer::BatchGetReplicaList(const std::vector<std::string>& object_keys) {
    std::vector<tl::expected<GetReplicaListResponse, ErrorCode>> results;
    results.reserve(object_keys.size());
    
    for (const auto& key : object_keys) {
        results.push_back(GetReplicaList(key));
    }
    
    return results;
}

} // namespace mooncake_conductor
```