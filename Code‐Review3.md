```text

# 函数：格式化打印目录列表
function(print_include_dirs)
    message(STATUS "=== STORE_INCLUDE_DIRS (${ARGC} directories) ===")
    
    if(NOT STORE_INCLUDE_DIRS)
        message(WARNING "STORE_INCLUDE_DIRS is empty!")
        return()
    endif()
    
    # 获取列表长度
    list(LENGTH STORE_INCLUDE_DIRS dir_count)
    message(STATUS "Total directories found: ${dir_count}")
    
    # 打印每个目录，带序号
    set(index 0)
    foreach(dir ${STORE_INCLUDE_DIRS})
        math(EXPR index "${index} + 1")
        
        # 检查目录是否存在
        if(EXISTS ${dir})
            message(STATUS "[${index}] ${dir} ✓")
        else()
            message(WARNING "[${index}] ${dir} ✗ (Directory not found)")
        endif()
        
        # 可选：打印目录下的头文件数量
        if(PRINT_HEADER_COUNT)
            file(GLOB header_files "${dir}/*.h" "${dir}/*.hpp")
            list(LENGTH header_files header_count)
            message(STATUS "     Contains ${header_count} header files")
        endif()
    endforeach()
    message(STATUS "================================================")
endfunction()

# 函数：打印目录树状结构
function(print_include_dir_tree)
    if(NOT STORE_INCLUDE_DIRS)
        return()
    endif()
    
    message(STATUS "=== STORE_INCLUDE_DIRS Tree Structure ===")
    
    # 按路径深度排序
    set(sorted_dirs ${STORE_INCLUDE_DIRS})
    list(SORT sorted_dirs)
    
    foreach(dir ${sorted_dirs})
        # 计算相对于源码目录的路径
        file(RELATIVE_PATH rel_dir ${CMAKE_SOURCE_DIR} ${dir})
        
        # 计算缩进（基于路径深度）
        string(REPLACE "/" ";" path_parts ${rel_dir})
        list(LENGTH path_parts depth)
        math(EXPR indent "${depth} * 2")
        
        # 生成缩进字符串
        string(REPEAT "  " ${indent} indent_str)
        
        # 获取目录名
        get_filename_component(dir_name ${dir} NAME)
        
        message(STATUS "${indent_str}├── ${dir_name}/")
        
        # 可选：打印目录下的文件
        if(PRINT_DIR_CONTENTS)
            file(GLOB dir_files "${dir}/*")
            foreach(file ${dir_files})
                get_filename_component(file_name ${file} NAME)
                if(IS_DIRECTORY ${file})
                    message(STATUS "${indent_str}│   ├── ${file_name}/")
                else()
                    get_filename_component(ext ${file} EXT)
                    if(ext STREQUAL ".h" OR ext STREQUAL ".hpp")
                        message(STATUS "${indent_str}│   ├── ${file_name} (header)")
                    else()
                        message(STATUS "${indent_str}│   ├── ${file_name}")
                    endif()
                endif()
            endforeach()
        endif()
    endforeach()
    message(STATUS "===========================================")
endfunction()

# 函数：验证包含目录的有效性
function(validate_include_dirs)
    message(STATUS "=== Validating STORE_INCLUDE_DIRS ===")
    
    set(valid_dirs "")
    set(invalid_dirs "")
    
    foreach(dir ${STORE_INCLUDE_DIRS})
        if(EXISTS ${dir} AND IS_DIRECTORY ${dir})
            list(APPEND valid_dirs ${dir})
            
            # 检查是否包含头文件
            file(GLOB header_files "${dir}/*.h" "${dir}/*.hpp")
            list(LENGTH header_files header_count)
            
            if(header_count GREATER 0)
                message(STATUS "✓ ${dir} (${header_count} headers)")
            else()
                message(STATUS "✓ ${dir} (no headers)")
            endif()
        else()
            list(APPEND invalid_dirs ${dir})
            message(WARNING "✗ ${dir} (invalid directory)")
        endif()
    endforeach()
    
    list(LENGTH valid_dirs valid_count)
    list(LENGTH invalid_dirs invalid_count)
    
    message(STATUS "Validation results:")
    message(STATUS "  Valid directories: ${valid_count}")
    message(STATUS "  Invalid directories: ${invalid_count}")
    message(STATUS "======================================")
    
    # 如果有无效目录，更新STORE_INCLUDE_DIRS
    if(invalid_count GREATER 0)
        set(STORE_INCLUDE_DIRS ${valid_dirs} PARENT_SCOPE)
        message(WARNING "Removed ${invalid_count} invalid directories from STORE_INCLUDE_DIRS")
    endif()
endfunction()

# ========== 使用示例 ==========

# 打印基本信息
print_include_dirs()

# 可选：打印树状结构
option(PRINT_STORE_DIR_TREE "Print directory tree structure" OFF)
if(PRINT_STORE_DIR_TREE)
    print_include_dir_tree()
endif()

# 可选：打印目录内容
option(PRINT_STORE_DIR_CONTENTS "Print directory contents" OFF)
if(PRINT_STORE_DIR_CONTENTS)
    set(PRINT_DIR_CONTENTS ON)
    print_include_dir_tree()
endif()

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