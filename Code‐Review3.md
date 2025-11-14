```text
Serialized data (hex): 80059534000000000000004320000000000000000000000000000000000000000000000000000000000000000094284b014b024b034b044b0574944e87942e
Serialized data (hex): 8005953400000000000000432062a05fac03f5470c9e1e66b43447b1cb321ec98e3afb509f531d0781dde12d5294284b064b074b084b094b0a74944e87942e
哈希结果 (十六进制): 62a05fac03f5470c9e1e66b43447b1cb321ec98e3afb509f531d0781dde12d52
哈希结果 (十六进制): 3b3f53cad691850fca841706606c71b1320e0515cca38dec3b48f3e3722052be

```

```c++
#include <iostream>
#include <vector>
#include <string>
#include <cstdint>
#include <openssl/sha.h>
#include <iomanip>
#include <sstream>
#include <cassert>

// 工具函数：十六进制字符串转换为字节数组
std::vector<uint8_t> hex_to_bytes(const std::string& hex) {
    std::vector<uint8_t> bytes;
    for (size_t i = 0; i < hex.length(); i += 2) {
        std::string byteString = hex.substr(i, 2);
        uint8_t byte = static_cast<uint8_t>(std::stoul(byteString, nullptr, 16));
        bytes.push_back(byte);
    }
    return bytes;
}

// 工具函数：字节数组转换为十六进制字符串
std::string bytes_to_hex(const std::vector<uint8_t>& bytes) {
    std::stringstream ss;
    ss << std::hex << std::setfill('0');
    for (uint8_t b : bytes) {
        ss << std::setw(2) << static_cast<int>(b);
    }
    return ss.str();
}

// SHA256计算函数
std::vector<uint8_t> sha256(const std::vector<uint8_t>& data) {
    std::vector<uint8_t> hash(SHA256_DIGEST_LENGTH);
    SHA256_CTX sha256_ctx;
    SHA256_Init(&sha256_ctx);
    SHA256_Update(&sha256_ctx, data.data(), data.size());
    SHA256_Final(hash.data(), &sha256_ctx);
    return hash;
}

// 固定的NONE_HASH值（32字节零）
const std::vector<uint8_t> NONE_HASH(32, 0);

// 测试用例结构
struct TestCase {
    std::string description;
    std::string serialized_hex;  // 从Python获取的序列化数据
    std::string expected_hash;   // 从Python获取的预期哈希
};

void run_consistency_test() {
    // 使用从Python输出中获取的测试数据（现在应该是固定的）
    std::vector<TestCase> test_cases = {
        {
            "区块1: tokens [1,2,3,4,5]",
            "8005952a000000000000000028580400000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000094284b014b024b034b044b0574944e87942e",
            "8dfeacbd943e9714503b0688f1945a5848f2d2c10053a78df60f7badf4e100eb"  // 替换为实际值
        },
        {
            "区块2: tokens [6,7,8,9,10]", 
            "8005952a000000000000000028588dfeacbd943e9714503b0688f1945a5848f2d2c10053a78df60f7badf4e100eb000000000000000000000000000000000000000000000000000000000000000094284b064b074b084b094b0a74944e87942e",
            "0baa9c39d423f8514de23bd1e54c90930bd301c3a9c3245ae0e99801ccb2540e"  // 替换为实际值
        }
    };
    
    std::cout << "开始哈希一致性测试...\n" << std::endl;
    
    bool all_passed = true;
    
    for (const auto& test_case : test_cases) {
        std::cout << "测试: " << test_case.description << std::endl;
        std::cout << "序列化数据长度: " << test_case.serialized_hex.length() / 2 << " 字节" << std::endl;
        
        // 将十六进制序列化数据转换为字节
        auto serialized_data = hex_to_bytes(test_case.serialized_hex);
        
        // 计算哈希
        auto hash_result = sha256(serialized_data);
        auto hash_hex = bytes_to_hex(hash_result);
        
        std::cout << "计算哈希: " << hash_hex << std::endl;
        std::cout << "预期哈希: " << test_case.expected_hash << std::endl;
        
        bool passed = (hash_hex == test_case.expected_hash);
        std::cout << "结果: " << (passed ? "通过" : "失败") << std::endl;
        std::cout << "---" << std::endl;
        
        if (!passed) {
            all_passed = false;
        }
    }
    
    std::cout << "总体结果: " << (all_passed ? "所有测试通过!" : "有测试失败!") << std::endl;
    
    // 断言确保所有测试通过
    assert(all_passed);
}

// 验证NONE_HASH是否正确设置
void verify_none_hash() {
    std::cout << "验证NONE_HASH值:" << std::endl;
    std::cout << "NONE_HASH (十六进制): " << bytes_to_hex(NONE_HASH) << std::endl;
    std::cout << "NONE_HASH 长度: " << NONE_HASH.size() << " 字节" << std::endl;
    
    // 验证是否为32字节零
    bool is_all_zero = true;
    for (auto byte : NONE_HASH) {
        if (byte != 0) {
            is_all_zero = false;
            break;
        }
    }
    std::cout << "NONE_HASH 全为零: " << (is_all_zero ? "是" : "否") << std::endl;
}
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