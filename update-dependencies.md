```c++
// kv_event_subscriber.h
#pragma once

#include <zmq.hpp>
#include <string>
#include <vector>
#include <atomic>
#include <thread>
#include <mutex>
#include <condition_variable>
#include <queue>
#include <optional>
#include <memory>
#include <cstdint>

namespace mooncake_conductor {

/**
 * @brief ZMQ事件订阅者，用于与Python ZmqEventPublisher通信
 * 
 * 支持实时事件订阅和可选的重放机制，线程安全。
 */
class ZmqEventSubscriber {
public:
    /// 配置参数结构体
    struct Config {
        std::vector<std::string> endpoints;          ///< 订阅地址列表
        std::optional<std::string> replay_endpoint;   ///< 重放请求地址（可选）
        std::string topic = "";                       ///< 订阅主题
        int recv_timeout_ms = 100;                    ///< 接收超时（毫秒）
        size_t max_queue_size = 10000;                ///< 最大队列大小
    };

    /// 接收到的消息结构
    struct EventMessage {
        std::string topic;                    ///< 消息主题
        uint64_t sequence;                   ///< 序列号
        std::vector<uint8_t> payload;        ///< MessagePack编码的有效载荷
        
        EventMessage(std::string t, uint64_t seq, std::vector<uint8_t> p)
            : topic(std::move(t)), sequence(seq), payload(std::move(p)) {}
    };

    explicit ZmqEventSubscriber(const Config& config);
    ~ZmqEventSubscriber();

    // 禁止拷贝和赋值
    ZmqEventSubscriber(const ZmqEventSubscriber&) = delete;
    ZmqEventSubscriber& operator=(const ZmqEventSubscriber&) = delete;

    /**
     * @brief 请求重放从指定序列号开始的事件
     * @param start_seq 起始序列号
     * @return 成功返回true
     * 
     * @note 需要配置replay_endpoint才有效
     */
    bool request_replay(uint64_t start_seq);

    /**
     * @brief 获取下一个事件（阻塞）
     * @param message 输出参数，存储接收到的事件
     * @param timeout_ms 超时时间（毫秒），-1表示无限等待
     * @return 成功获取事件返回true，超时或关闭返回false
     */
    bool get_next_event(EventMessage& message, int timeout_ms = -1);

    /**
     * @brief 非阻塞方式尝试获取下一个事件
     * @param message 输出参数，存储接收到的事件
     * @return 成功获取事件返回true，无事件返回false
     */
    bool try_get_event(EventMessage& message);

    /**
     * @brief 关闭订阅者并释放资源
     */
    void shutdown();

    /**
     * @brief 检查是否正在运行
     */
    bool is_running() const { return running_.load(); }

    /**
     * @brief 获取当前队列中的事件数量
     */
    size_t queue_size() const;

private:
    // 端点端口偏移（与Python端保持一致）
    static std::string offset_endpoint_port(const std::string& endpoint, int data_parallel_rank);
    
    // 接收线程主循环
    void receive_loop();
    
    // 处理重放响应
    bool process_replay_response();

    Config config_;
    zmq::context_t context_;
    std::unique_ptr<zmq::socket_t> subscriber_;
    std::unique_ptr<zmq::socket_t> replay_socket_;
    
    std::thread recv_thread_;
    std::atomic<bool> running_{false};
    
    // 线程安全的事件队列
    std::queue<EventMessage> event_queue_;
    mutable std::mutex queue_mutex_;
    std::condition_variable event_cv_;
};

} // end namespace mooncake_conductor
```


```c++
// kv_event_subscriber.cpp
#include "kv_event_subscriber.h"

#include <zmq_addon.hpp>

#include <iostream>
#include <chrono>
#include <cstring>
#include <algorithm>

namespace {

// 平台相关的字节序转换头文件
#ifdef _WIN32
    #include <winsock2.h>
    #include <ws2tcpip.h>
    #ifndef be64toh
        #define be64toh(x) _byteswap_uint64(x)
    #endif
    #ifndef htobe64
        #define htobe64(x) _byteswap_uint64(x)
    #endif
#else
    #include <arpa/inet.h>
#endif

}

namespace mooncake_conductor {

ZmqEventSubscriber::ZmqEventSubscriber(const Config& config)
    : config_(config)
    , context_(1)  // 单I/O线程
    , running_(true) {
    
    // 参数验证
    if (config_.endpoints.empty()) {
        throw std::invalid_argument("At least one endpoint must be specified");
    }

    // 创建SUB套接字
    subscriber_ = std::make_unique<zmq::socket_t>(context_, ZMQ_SUB);
    subscriber_->set(zmq::sockopt::linger, 0);  // 立即关闭
    
    // 连接到所有端点
    for (const auto& endpoint : config_.endpoints) {
        try {
            subscriber_->connect(endpoint);
            std::cout << "Connected to endpoint: " << endpoint << std::endl;
        } catch (const zmq::error_t& e) {
            std::cerr << "Failed to connect to " << endpoint << ": " << e.what() << std::endl;
            throw;
        }
    }
    
    // 设置订阅主题
    subscriber_->set(zmq::sockopt::subscribe, 
                    config_.topic.empty() ? "" : config_.topic);
    
    // 创建重放套接字（如果配置了重放端点）
    if (config_.replay_endpoint) {
        try {
            replay_socket_ = std::make_unique<zmq::socket_t>(context_, ZMQ_REQ);
            replay_socket_->set(zmq::sockopt::linger, 0);
            replay_socket_->set(zmq::sockopt::rcvtimeo, 5000);  // 5秒超时
            replay_socket_->connect(*config_.replay_endpoint);
            std::cout << "Connected to replay endpoint: " << *config_.replay_endpoint << std::endl;
        } catch (const zmq::error_t& e) {
            std::cerr << "Failed to connect to replay endpoint: " << e.what() << std::endl;
            replay_socket_.reset();
        }
    }
    
    // 启动接收线程
    recv_thread_ = std::thread(&ZmqEventSubscriber::receive_loop, this);
    std::cout << "ZmqEventSubscriber started with " << config_.endpoints.size() << " endpoints" << std::endl;
}

ZmqEventSubscriber::~ZmqEventSubscriber() {
    shutdown();
}

void ZmqEventSubscriber::shutdown() {
    if (!running_.exchange(false)) {
        return;  // 已经关闭
    }
    
    // 通知接收线程退出
    event_cv_.notify_all();
    
    // 等待接收线程结束
    if (recv_thread_.joinable()) {
        recv_thread_.join();
    }
    
    // 关闭套接字
    if (subscriber_) {
        subscriber_->close();
    }
    if (replay_socket_) {
        replay_socket_->close();
    }
    
    // 清空队列
    {
        std::lock_guard<std::mutex> lock(queue_mutex_);
        std::queue<EventMessage> empty;
        std::swap(event_queue_, empty);
    }
    
    context_.close();
    std::cout << "ZmqEventSubscriber shutdown completed" << std::endl;
}

bool ZmqEventSubscriber::request_replay(uint64_t start_seq) {
    if (!replay_socket_) {
        std::cerr << "Replay not configured: no replay endpoint" << std::endl;
        return false;
    }
    
    try {
        // 发送重放请求：[start_seq_bytes]
        zmq::message_t request_msg(sizeof(uint64_t));
        uint64_t network_seq = htobe64(start_seq);
        std::memcpy(request_msg.data(), &network_seq, sizeof(uint64_t));
        
        if (!replay_socket_->send(request_msg, zmq::send_flags::none)) {
            std::cerr << "Failed to send replay request" << std::endl;
            return false;
        }
        
        // 处理重放响应
        return process_replay_response();
        
    } catch (const zmq::error_t& e) {
        std::cerr << "Replay request failed: " << e.what() << std::endl;
        return false;
    }
}

bool ZmqEventSubscriber::get_next_event(EventMessage& message, int timeout_ms) {
    std::unique_lock<std::mutex> lock(queue_mutex_);
    
    if (timeout_ms >= 0) {
        // 带超时的等待
        auto timeout = std::chrono::milliseconds(timeout_ms);
        if (!event_cv_.wait_for(lock, timeout, 
                               [this] { return !event_queue_.empty() || !running_; })) {
            return false;  // 超时
        }
    } else {
        // 无限等待
        event_cv_.wait(lock, [this] { return !event_queue_.empty() || !running_; });
    }
    
    if (!running_ || event_queue_.empty()) {
        return false;
    }
    
    message = std::move(event_queue_.front());
    event_queue_.pop();
    return true;
}

bool ZmqEventSubscriber::try_get_event(EventMessage& message) {
    std::lock_guard<std::mutex> lock(queue_mutex_);
    
    if (event_queue_.empty()) {
        return false;
    }
    
    message = std::move(event_queue_.front());
    event_queue_.pop();
    return true;
}

size_t ZmqEventSubscriber::queue_size() const {
    std::lock_guard<std::mutex> lock(queue_mutex_);
    return event_queue_.size();
}

std::string ZmqEventSubscriber::offset_endpoint_port(const std::string& endpoint, int data_parallel_rank) {
    if (data_parallel_rank == 0 || endpoint.empty()) {
        return endpoint;
    }

    if (endpoint.find("inproc://") != std::string::npos) {
        return endpoint + "_dp" + std::to_string(data_parallel_rank);
    }
    
    if (endpoint.find("tcp://") != std::string::npos) {
        auto colon_pos = endpoint.rfind(':');
        if (colon_pos != std::string::npos) {
            std::string base_addr = endpoint.substr(0, colon_pos);
            int base_port = std::stoi(endpoint.substr(colon_pos + 1));
            int new_port = base_port + data_parallel_rank;
            return base_addr + ":" + std::to_string(new_port);
        }
    }
    
    throw std::invalid_argument("Invalid endpoint: must contain 'inproc://' or 'tcp://'");
}

void ZmqEventSubscriber::receive_loop() {
    zmq::pollitem_t poll_item = {static_cast<void*>(*subscriber_), 0, ZMQ_POLLIN, 0};
    
    while (running_.load()) {
        try {
            // 非阻塞轮询
            int rc = zmq_poll(&poll_item, 1, config_.recv_timeout_ms);
            
            if (rc == 0) {
                continue;  // 超时，继续循环
            }
            
            if (rc < 0) {
                if (errno == ETERM) {
                    break;  // 上下文终止
                }
                std::cerr << "Poll error: " << zmq_strerror(errno) << std::endl;
                continue;
            }
            
            if (poll_item.revents & ZMQ_POLLIN) {
                // 接收多部分消息：[topic, sequence, payload]
                std::vector<zmq::message_t> messages;
                zmq::recv_result_t result = zmq::recv_multipart(*subscriber_, 
                    std::back_inserter(messages), zmq::recv_flags::dontwait);
                
                if (result && *result == 3) {
                    // 解析消息
                    std::string topic(messages[0].data<char>(), messages[0].size());
                    
                    if (messages[1].size() == sizeof(uint64_t)) {
                        uint64_t seq_be;
                        std::memcpy(&seq_be, messages[1].data(), sizeof(uint64_t));
                        uint64_t sequence = be64toh(seq_be);
                        
                        // 复制payload数据
                        const uint8_t* payload_data = static_cast<const uint8_t*>(messages[2].data());
                        std::vector<uint8_t> payload(payload_data, 
                                                   payload_data + messages[2].size());
                        
                        // 创建事件消息
                        EventMessage event(topic, sequence, std::move(payload));
                        
                        // 添加到队列
                        {
                            std::lock_guard<std::mutex> lock(queue_mutex_);
                            if (event_queue_.size() < config_.max_queue_size) {
                                event_queue_.push(std::move(event));
                            } else {
                                std::cerr << "Event queue full, dropping message" << std::endl;
                            }
                        }
                        event_cv_.notify_one();
                        
                    } else {
                        std::cerr << "Invalid sequence size: " << messages[1].size() << std::endl;
                    }
                } else {
                    std::cerr << "Invalid message format, expected 3 parts" << std::endl;
                }
            }
            
        } catch (const zmq::error_t& e) {
            if (e.num() == ETERM) {
                break;  // 正常退出
            }
            std::cerr << "Receive error: " << e.what() << std::endl;
            std::this_thread::sleep_for(std::chrono::milliseconds(100)); // 错误时稍作休息
        }
    }
    
    std::cout << "Receive thread exiting" << std::endl;
}

bool ZmqEventSubscriber::process_replay_response() {
    if (!replay_socket_) {
        return false;
    }
    
    try {
        zmq::message_t response;
        auto result = replay_socket_->recv(response, zmq::recv_flags::none);
        
        if (!result) {
            std::cerr << "Failed to receive replay response" << std::endl;
            return false;
        }
        
        // 简化处理：假设重放响应是单个消息包
        // 实际实现需要根据Python端的流式响应进行调整
        std::cout << "Replay response received, size: " << response.size() << " bytes" << std::endl;
        return true;
        
    } catch (const zmq::error_t& e) {
        std::cerr << "Replay response error: " << e.what() << std::endl;
        return false;
    }
}

} // end namespace mooncake_conductor
```

```bash
#!/bin/bash

get_git_repo_path() {
    local input_path="${1:-.}"
    local target_dir
    
    if [ ! -e "$input_path" ]; then
        echo "Error: The path '$input_path' does not exist." >&2
        return 1
    fi
    
    if [ -d "$input_path" ]; then
        target_dir="$input_path"
    else
        target_dir=$(dirname "$input_path")
    fi
    
    if command -v git >/dev/null 2>&1; then
        local git_root
        if git_root=$(git -C "$target_dir" rev-parse --show-toplevel 2>/dev/null); then
            echo "$git_root"
            return 0
        fi
    fi
    
    local current_dir=$(cd "$target_dir" && pwd)
    local max_depth=50
    local depth=0
    
    while [ "$current_dir" != "/" ] && [ $depth -lt $max_depth ]; do
        if [ -d "$current_dir/.git" ]; then
            echo "$current_dir"
            return 0
        fi

        if [ -f "$current_dir/.git" ]; then
            local git_file_content
            git_file_content=$(head -n1 "$current_dir/.git" 2>/dev/null)
            if [[ "$git_file_content" == "gitdir:"* ]]; then
                echo "$current_dir"
                return 0
            fi
        fi
        
        current_dir=$(dirname "$current_dir")
        ((depth++))
    done
    
    echo "Error: The path '$input_path' is not within a git repository." >&2
    return 1
}

# Color definitions
GREEN="\033[0;32m"
BLUE="\033[0;34m"
YELLOW="\033[0;33m"
RED="\033[0;31m"
NC="\033[0m" # No Color

# Configuration

GITHUB_PROXY=${GITHUB_PROXY:-"https://github.com"}
GOVER=1.23.8

# Function to print section headers
print_section() {
    echo -e "\n${BLUE}=== $1 ===${NC}"
}

# Function to print success messages
print_success() {
    echo -e "${GREEN}✓ $1${NC}"
}

# Function to print error messages and exit
print_error() {
    echo -e "${RED}✗ ERROR: $1${NC}"
    exit 1
}

# Function to check command success
check_success() {
    if [ $? -ne 0 ]; then
        print_error "$1"
    fi
}

# Install system packages
print_section "Installing system packages"
echo -e "${YELLOW}This may take a few minutes...${NC}"

SYSTEM_PACKAGES="libzmq3-dev"

apt-get install -y $SYSTEM_PACKAGES
check_success "Failed to install system packages"
print_success "System packages installed successfully"


# Install Thirdparties Packages
REPO_ROOT=$(get_git_repo_path)
THIRDPARTIES_DIR="${REPO_ROOT}/thirdparties"


# Ensure thirdparties directory exists
if [ ! -d "${THIRDPARTIES_DIR}" ]; then
    mkdir -p "${THIRDPARTIES_DIR}"
    check_success "Failed to create thirdparties directory"
fi

# Change to thirdparties directory
cd "${REPO_ROOT}/thirdparties"
check_success "Failed to change to thirdparties directory"


# Install cppzmq (From source, similar to yalantinglibs)
print_section "Installing cppzmq from source"

CPPZMQ_DIR="${THIRDPARTIES_DIR}/cppzmq"

# Check if cppzmq directory already exists
if [ -d "$CPPZMQ_DIR" ]; then
    echo -e "${YELLOW}cppzmq directory already exists. Removing for fresh install...${NC}"
    rm -rf "$CPPZMQ_DIR"
    check_success "Failed to remove existing cppzmq directory"
fi

# Clone cppzmq
echo "Cloning cppzmq from ${GITHUB_PROXY}/zeromq/cppzmq.git"
git clone ${GITHUB_PROXY}/zeromq/cppzmq.git "$CPPZMQ_DIR"
check_success "Failed to clone cppzmq"

# Build and install cppzmq
cd "$CPPZMQ_DIR"
check_success "Failed to change to cppzmq directory"

# Checkout a specific stable version v4.11.0
echo "Checking out cppzmq version v4.11.0..."
git checkout v4.11.0
check_success "Failed to checkout cppzmq version v4.11.0"

mkdir -p build
check_success "Failed to create build directory"

cd build
check_success "Failed to change to build directory"

echo "Configuring cppzmq..."
# Key configuration: Ensure it finds the system-installed libzmq and installs to a local directory within thirdparties
cmake .. \
    -DCMAKE_INSTALL_PREFIX=/usr/local \
    -DCPPZMQ_BUILD_TESTS=OFF
check_success "Failed to configure cppzmq"

echo "Building cppzmq (using $(nproc) cores)..."
cmake --build . -j$(nproc)
check_success "Failed to build cppzmq"

echo "Installing cppzmq..."
cmake --install .
check_success "Failed to install cppzmq"

ldconfig

print_success "cppzmq installed successfully"



# Download nlohmann/json only-hpp lib
print_section "Downloading nlohmann/json"
NLOHMANN_DIR="${THIRDPARTIES_DIR}/nlohmann"

# 检查是否已存在非空的json.hpp文件
if [ -f "${NLOHMANN_DIR}/json.hpp" ] && [ -s "${NLOHMANN_DIR}/json.hpp" ]; then
    print_success "nlohmann/json header already exists and is non-empty. Skipping download."
else
    # 清理现有安装（只有当文件不存在或为空时才执行）
    if [ -d "${NLOHMANN_DIR}" ]; then
        echo -e "${YELLOW}Existing nlohmann directory found. Cleaning up...${NC}"
        rm -rf "${NLOHMANN_DIR}"
        check_success "Failed to remove existing nlohmann directory"
    fi

    mkdir -p "${NLOHMANN_DIR}"
    check_success "Failed to create nlohmann directory"

    # 下载单个头文件（v3.11.3）
    JSON_URL="${GITHUB_PROXY}/nlohmann/json/releases/download/v3.11.3/json.hpp"
    echo "Downloading nlohmann/json from ${JSON_URL}"
    wget --show-progress -O "${NLOHMANN_DIR}/json.hpp" "${JSON_URL}"
    check_success "Failed to download nlohmann/json header"

    # 验证文件完整性（基本检查）
    if [ ! -s "${NLOHMANN_DIR}/json.hpp" ]; then
        print_error "Downloaded json.hpp is empty"
    fi

    print_success "nlohmann/json header installed successfully at ${NLOHMANN_DIR}/json.hpp"
fi
```

```CMakeLists.txt
project(MooncakeConductor)

find_package(OpenSSL REQUIRED)
find_package(Python3 REQUIRED COMPONENTS Interpreter Development)
find_package(Boost REQUIRED COMPONENTS python3)
find_package(cppzmq REQUIRED)

file(GLOB_RECURSE MOONCAKE_CONDUCTOR_SOURCES
    "src/*.cpp"
    "src/*.cxx"
    "src/*.cc"
    "test/*.cpp"
)

file(GLOB_RECURSE ALL_HEADER_DIRS 
    LIST_DIRECTORIES true
    ${CMAKE_CURRENT_SOURCE_DIR}/include/*
)
set(INCLUDE_DIRS "")
foreach(dir ${ALL_HEADER_DIRS})
    if(IS_DIRECTORY ${dir})
        list(APPEND INCLUDE_DIRS ${dir})
    endif()
endforeach()
list(REMOVE_DUPLICATES INCLUDE_DIRS)

# 获取项目根目录 (Mooncake/)
set(THIRDPARTY_DIR ${CMAKE_CURRENT_SOURCE_DIR}/../thirdparties)

# 验证 nlohmann/json.hpp 是否存在
if(NOT EXISTS ${THIRDPARTY_DIR}/nlohmann/json.hpp)
    message(WARNING "nlohmann/json.hpp not found at ${THIRDPARTY_DIR}/nlohmann/json.hpp")
    message(WARNING "Please ensure thirdparty directory structure is correct:")
    message(WARNING "  Mooncake/")
    message(WARNING "  ├── thirdparty/")
    message(WARNING "  │   └── nlohmann/")
    message(WARNING "  │       └── json.hpp")
endif()

add_executable(mooncake_conductor ${MOONCAKE_CONDUCTOR_SOURCES})

target_include_directories(mooncake_conductor PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/include
    ${CMAKE_CURRENT_SOURCE_DIR}/src
    ${INCLUDE_DIRS}
    ${Python3_INCLUDE_DIRS}
    ${Boost_INCLUDE_DIRS}
    ${THIRDPARTY_DIR}
)

target_include_directories(mooncake_conductor PRIVATE
    ${CMAKE_SOURCE_DIR}/mooncake-store/include
    ${CMAKE_SOURCE_DIR}/mooncake-store/include/cachelib_memory_allocator
    ${CMAKE_SOURCE_DIR}/mooncake-store/include/cachelib_memory_allocator/include
    ${CMAKE_SOURCE_DIR}/mooncake-store/include/cachelib_memory_allocator/fake_include
    ${CMAKE_SOURCE_DIR}/mooncake-store/include/cachelib_memory_allocator/common
    ${CMAKE_SOURCE_DIR}/mooncake-store/include/hf3fs
    ${CMAKE_SOURCE_DIR}/mooncake-store/include/offset_allocator
    ${CMAKE_SOURCE_DIR}/mooncake-store/include/utils
)


target_link_libraries(mooncake_conductor PRIVATE
    mooncake_store
    pthread
    mooncake_common
    OpenSSL::SSL
    OpenSSL::Crypto
    Boost::boost
    Boost::python3
    ${Python3_LIBRARIES}
    cppzmq
)

install(TARGETS mooncake_conductor DESTINATION bin)


message(STATUS "Found Python3: ${Python3_VERSION}")
message(STATUS "Found Boost: ${Boost_VERSION}")
message(STATUS "Boost Python component: python3")
message(STATUS "Found cppzmq: ${cppzmq_VERSION}")
```
