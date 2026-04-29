# 高性能消息队列系统 (C++ 版)

一个功能完整的高性能消息队列系统，采用现代化C++开发，支持消息发布订阅、持久化、失败重试、死信队列、并发消费、消息过滤、优先级队列、状态监控与日志记录、权限分级等功能。

---

## 目录

- [功能特性](#功能特性)
- [系统架构](#系统架构)
- [目录结构](#目录结构)
- [环境要求](#环境要求)
- [编译安装](#编译安装)
- [快速开始](#快速开始)
- [核心模块说明](#核心模块说明)
- [示例程序](#示例程序)
- [测试](#测试)
- [权限管理](#权限管理)
- [监控与日志](#监控与日志)

---

## 功能特性

### 核心功能

| 功能 | 描述 |
|------|------|
| **消息发布订阅** | 支持生产者-消费者模型，多主题多分区 |
| **消息持久化** | 支持WAL预写日志和段存储 |
| **优先级队列** | 支持10级优先级（LOWEST=0到HIGHEST=9） |
| **失败重试** | 可配置最大重试次数和退避策略 |
| **死信队列** | 重试失败的消息自动进入死信队列 |
| **并发消费** | 支持多消费者组，负载均衡和广播模式 |
| **消息过滤** | 支持按优先级、属性、内容等多维度过滤 |
| **权限分级** | 7级角色权限，细粒度访问控制 |
| **状态监控** | 实时监控系统状态、性能指标 |
| **日志记录** | 支持控制台和文件输出，异步日志 |

### 技术亮点

- **线程安全**：所有核心组件都支持多线程并发访问
- **高性能**：零拷贝设计，异步处理，批量操作
- **可扩展性**：模块化设计，易于扩展和定制
- **代码规范**：详细注释，统一编码风格，完整示例

---

## 系统架构

### 整体架构

```
┌─────────────────────────────────────────────────────────────────┐
│                        应用层 (Application)                        │
│  ┌─────────────┐  ┌─────────────┐  ┌─────────────────────────┐  │
│  │  Producer   │  │  Consumer   │  │     Admin Console       │  │
│  │  (生产者)   │  │  (消费者)   │  │     (管理控制台)         │  │
│  └──────┬──────┘  └──────┬──────┘  └───────────┬─────────────┘  │
└─────────┼────────────────┼──────────────────────┼──────────────────┘
          │                │                      │
          ▼                ▼                      ▼
┌─────────────────────────────────────────────────────────────────┐
│                      API层 (API Layer)                           │
│  ┌───────────────────────────────────────────────────────────┐  │
│  │  发布API │ 消费API │ 管理API │ 监控API │ 权限API         │  │
│  └───────────────────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────────┘
          │
          ▼
┌─────────────────────────────────────────────────────────────────┐
│                     核心层 (Core Layer)                          │
│  ┌───────────────────────────────────────────────────────────┐  │
│  │                      Broker (消息中间件)                    │  │
│  │  ┌──────────┐ ┌──────────┐ ┌──────────┐ ┌──────────┐    │  │
│  │  │  Topic   │ │  Queue   │ │  Topic   │ │  Queue   │    │  │
│  │  │ (主题管理)│ │ (队列管理)│ │ (主题管理)│ │ (队列管理)│    │  │
│  │  └──────────┘ └──────────┘ └──────────┘ └──────────┘    │  │
│  └───────────────────────────────────────────────────────────┘  │
│  ┌─────────────┐  ┌─────────────┐  ┌───────────────────────┐  │
│  │  发布订阅   │  │  消息路由   │  │  分区/负载均衡        │  │
│  └─────────────┘  └─────────────┘  └───────────────────────┘  │
└─────────────────────────────────────────────────────────────────┘
          │
          ▼
┌─────────────────────────────────────────────────────────────────┐
│                   持久化层 (Persistence Layer)                   │
│  ┌─────────────────┐  ┌──────────────────────────────────────┐  │
│  │  WAL (预写日志)  │  │      MessageStore (消息存储)         │  │
│  │                 │  │  ┌──────────┐ ┌──────────┐         │  │
│  │  - 原子写入     │  │  │ Segment  │ │ Segment  │  ...    │  │
│  │  - 崩溃恢复     │  │  │ (日志段) │ │ (日志段) │         │  │
│  │  - 检查点       │  │  └──────────┘ └──────────┘         │  │
│  └─────────────────┘  └──────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────────┘
          │
          ▼
┌─────────────────────────────────────────────────────────────────┐
│                    基础设施层 (Infrastructure Layer)              │
│  ┌─────────────┐  ┌─────────────┐  ┌───────────────────────┐  │
│  │  权限管理   │  │  状态监控   │  │      日志记录         │  │
│  │  (Auth)    │  │ (Monitor)  │  │      (Logger)         │  │
│  └─────────────┘  └─────────────┘  └───────────────────────┘  │
└─────────────────────────────────────────────────────────────────┘
```

### 核心组件说明

| 组件 | 说明 |
|------|------|
| **Message** | 消息的基本数据结构，包含消息头、消息体、优先级、状态等 |
| **Topic** | 消息主题，支持多分区，消息发布的目标 |
| **Queue** | 消息队列，支持FIFO、优先级、延迟、死信四种类型 |
| **Broker** | 消息中间件核心，管理所有主题、队列、生产者、消费者 |
| **Producer** | 消息生产者，负责将消息发布到Broker |
| **Consumer** | 消息消费者，负责从Broker消费消息 |
| **WAL** | 预写日志，确保消息持久化和崩溃恢复 |
| **MessageStore** | 消息存储，管理消息的持久化存储和索引 |
| **PermissionManager** | 权限管理器，负责用户认证和权限检查 |
| **StatusMonitor** | 状态监控器，收集系统指标和管理告警 |
| **Logger** | 日志记录器，支持控制台和文件输出 |

---

## 目录结构

```
039/
├── CMakeLists.txt              # CMake构建配置
├── README.md                   # 项目说明文档
├── include/                    # 头文件目录
│   ├── core/                   # 核心模块
│   │   ├── Message.h           # 消息定义
│   │   ├── Topic.h             # 主题定义
│   │   ├── Queue.h             # 队列定义
│   │   └── Broker.h            # Broker定义
│   ├── persistence/            # 持久化模块
│   │   ├── WAL.h               # 预写日志定义
│   │   └── MessageStore.h      # 消息存储定义
│   ├── pubsub/                 # 发布订阅模块
│   │   ├── Producer.h          # 生产者定义
│   │   └── Publisher.h         # 发布者定义
│   ├── consumer/               # 消费者模块
│   │   ├── Consumer.h          # 消费者定义
│   │   ├── ConsumerGroup.h     # 消费者组定义
│   │   └── MessageFilter.h     # 消息过滤器定义
│   ├── auth/                   # 权限模块
│   │   ├── User.h              # 用户定义
│   │   └── PermissionManager.h # 权限管理器定义
│   └── monitoring/             # 监控模块
│       ├── Logger.h            # 日志记录器定义
│       └── StatusMonitor.h     # 状态监控器定义
├── src/                        # 源文件目录
│   ├── core/
│   │   ├── Message.cpp
│   │   ├── Topic.cpp
│   │   ├── Queue.cpp
│   │   └── Broker.cpp
│   ├── persistence/
│   │   ├── WAL.cpp
│   │   └── MessageStore.cpp
│   ├── pubsub/
│   │   ├── Producer.cpp
│   │   └── Publisher.cpp
│   ├── consumer/
│   │   ├── Consumer.cpp
│   │   ├── ConsumerGroup.cpp
│   │   └── MessageFilter.cpp
│   ├── auth/
│   │   ├── User.cpp
│   │   └── PermissionManager.cpp
│   └── monitoring/
│       ├── Logger.cpp
│       └── StatusMonitor.cpp
├── examples/                   # 示例程序
│   ├── basic_example.cpp       # 基础示例
│   ├── pubsub_example.cpp      # 发布订阅示例
│   ├── persistence_example.cpp # 持久化示例
│   ├── concurrent_example.cpp  # 并发示例
│   └── full_example.cpp        # 完整功能示例
├── tests/                      # 测试程序
│   └── core_tests.cpp          # 核心功能测试
├── data/                       # 数据目录
└── logs/                       # 日志目录
```

---

## 环境要求

### 编译器

- **Windows**: Visual Studio 2017 或更高版本
- **Linux**: GCC 7.0+ 或 Clang 5.0+
- **macOS**: Clang 5.0+

### 构建工具

- **CMake**: 3.10 或更高版本

### 依赖库

- **C++标准库**: C++17 或更高版本
- **线程库**: 标准线程库 (`<thread>`, `<mutex>`, `<condition_variable>`)

---

## 编译安装

### Windows (Visual Studio)

```powershell
# 1. 创建构建目录
mkdir build
cd build

# 2. 生成Visual Studio项目文件
cmake .. -G "Visual Studio 16 2019" -A x64

# 3. 打开解决方案并编译
# 或者使用命令行编译
cmake --build . --config Release

# 4. 运行示例程序
.\Release\basic_example.exe
.\Release\full_example.exe

# 5. 运行测试
.\Release\core_tests.exe
```

### Windows (MinGW)

```powershell
# 1. 创建构建目录
mkdir build
cd build

# 2. 生成Makefile
cmake .. -G "MinGW Makefiles" -DCMAKE_BUILD_TYPE=Release

# 3. 编译
mingw32-make -j4

# 4. 运行示例程序
.\basic_example.exe
.\full_example.exe

# 5. 运行测试
.\core_tests.exe
```

### Linux / macOS

```bash
# 1. 创建构建目录
mkdir build
cd build

# 2. 生成Makefile
cmake .. -DCMAKE_BUILD_TYPE=Release

# 3. 编译
make -j4

# 4. 运行示例程序
./basic_example
./full_example

# 5. 运行测试
./core_tests
```

### CMake构建选项

| 选项 | 说明 | 默认值 |
|------|------|--------|
| `CMAKE_BUILD_TYPE` | 构建类型 (Debug/Release/RelWithDebInfo) | Debug |
| `BUILD_SHARED_LIBS` | 构建共享库 | OFF |

---

## 快速开始

### 基础使用示例

```cpp
#include <iostream>
#include "Broker.h"
#include "Producer.h"
#include "Consumer.h"
#include "Logger.h"

using namespace mq;
using namespace mq::monitoring;

int main() {
    // 1. 初始化日志
    LoggerConfig logConfig;
    logConfig.minLevel = LogLevel::INFO;
    Logger::getInstance().initialize(logConfig);
    
    // 2. 初始化Broker
    BrokerConfig brokerConfig;
    Broker& broker = Broker::getInstance();
    broker.initialize(brokerConfig);
    broker.start();
    
    // 3. 创建主题
    std::string topic = "my.topic";
    broker.createTopic(topic);
    
    // 4. 创建生产者并发布消息
    Producer producer;
    producer.initialize();
    producer.send(topic, "Hello, MQ!");
    producer.send(topic, "This is a test message");
    producer.close();
    
    // 5. 创建消费者并消费消息
    ConsumerConfig consumerConfig;
    consumerConfig.groupId = "my.group";
    consumerConfig.autoOffsetReset = OffsetResetStrategy::EARLIEST;
    
    Consumer consumer(consumerConfig);
    consumer.initialize();
    consumer.subscribe(topic);
    
    // 消费消息
    auto records = consumer.poll(1000);
    for (const auto& record : records) {
        std::cout << "Consumed: " << record.value << std::endl;
    }
    consumer.close();
    
    // 6. 清理
    broker.stop();
    Logger::getInstance().shutdown();
    
    return 0;
}
```

### 使用优先级队列

```cpp
#include "Message.h"
#include "Producer.h"

using namespace mq;

// 发布不同优先级的消息
void publishWithPriority(Producer& producer, const std::string& topic) {
    // 高优先级消息
    producer.send(topic, "Urgent message", MessagePriority::HIGHEST);
    
    // 普通优先级消息
    producer.send(topic, "Normal message", MessagePriority::NORMAL);
    
    // 低优先级消息
    producer.send(topic, "Low priority message", MessagePriority::LOW);
}

// 使用优先级过滤器消费
void consumeHighPriority(Consumer& consumer, const std::string& topic) {
    // 只消费高优先级消息
    auto filter = std::make_shared<PriorityFilter>(
        MessagePriority::HIGH, 
        MessagePriority::HIGHEST
    );
    consumer.setFilter(filter);
    consumer.subscribe(topic);
    
    // 消费消息（只有高优先级的会被消费）
    auto records = consumer.poll(1000);
}
```

### 使用消息过滤

```cpp
#include "MessageFilter.h"

using namespace mq;

// 复合过滤器：优先级 >= NORMAL 且 type = "important"
auto createFilter() {
    auto composite = std::make_shared<CompositeFilter>(FilterLogic::AND);
    
    // 条件1：优先级 >= NORMAL
    auto priorityFilter = std::make_shared<PriorityFilter>(
        MessagePriority::NORMAL, 
        MessagePriority::HIGHEST
    );
    
    // 条件2：type属性等于"important"
    auto propertyFilter = std::make_shared<PropertyFilter>(
        "type", 
        FilterOperator::EQUALS, 
        "important"
    );
    
    composite->addFilter(priorityFilter);
    composite->addFilter(propertyFilter);
    
    return composite;
}

// 使用过滤器
void useFilter(Consumer& consumer) {
    consumer.setFilter(createFilter());
}
```

---

## 核心模块说明

### 1. 消息系统 (Message)

消息是系统中传递的基本数据单元，包含以下核心属性：

| 属性 | 类型 | 说明 |
|------|------|------|
| `messageId` | `std::string` | 消息唯一标识符（UUID格式） |
| `topic` | `std::string` | 消息所属主题 |
| `priority` | `MessagePriority` | 消息优先级 |
| `timestamp` | `int64_t` | 发布时间戳（毫秒） |
| `expirationTime` | `int64_t` | 过期时间戳 |
| `retryCount` | `int` | 当前重试次数 |
| `maxRetryCount` | `int` | 最大重试次数 |
| `status` | `MessageStatus` | 消息状态 |
| `properties` | `std::unordered_map` | 自定义属性 |
| `body` | `std::string` | 消息体内容 |

**消息优先级** (MessagePriority):

```cpp
enum class MessagePriority : int {
    LOWEST = 0,      // 最低优先级
    LOW = 2,          // 低优先级
    NORMAL = 5,       // 普通优先级（默认）
    HIGH = 7,         // 高优先级
    HIGHEST = 9       // 最高优先级
};
```

**消息状态** (MessageStatus):

```cpp
enum class MessageStatus : int {
    PENDING = 0,      // 待处理
    PROCESSING = 1,   // 处理中
    CONSUMED = 2,     // 已消费
    RETRYING = 3,     // 重试中
    DEAD_LETTER = 4,  // 死信
    EXPIRED = 5       // 已过期
};
```

### 2. 队列系统 (Queue)

系统支持四种类型的队列：

| 队列类型 | 类名 | 说明 |
|----------|------|------|
| **普通队列** | `Queue` | FIFO先进先出队列 |
| **优先级队列** | `PriorityQueue` | 高优先级消息优先出队 |
| **延迟队列** | `DelayQueue` | 消息在指定延迟后才能被消费 |
| **死信队列** | `DeadLetterQueue` | 存储无法正常消费的消息 |

### 3. 发布订阅系统

#### 生产者 (Producer)

生产者负责将消息发布到Broker，支持以下特性：

- **同步发送**: 阻塞等待发送确认
- **异步发送**: 非阻塞，通过回调通知结果
- **批量发送**: 批量发送多条消息，提高吞吐量
- **事务支持**: 支持事务性消息发送

**生产者配置** (ProducerConfig):

| 配置项 | 类型 | 默认值 | 说明 |
|--------|------|--------|------|
| `clientId` | `std::string` | 自动生成 | 客户端标识 |
| `deliveryMode` | `DeliveryMode` | `AT_LEAST_ONCE` | 投递模式 |
| `maxRetries` | `int` | 3 | 最大重试次数 |
| `batchSize` | `size_t` | 16KB | 批量大小 |
| `lingerMs` | `int64_t` | 5ms | 延迟发送时间 |

#### 消费者 (Consumer)

消费者负责从Broker消费消息，支持以下特性：

- **自动/手动确认**: 支持自动提交偏移量或手动确认
- **消息过滤**: 支持按优先级、属性等过滤消息
- **消费者组**: 同一消费者组的消费者负载均衡消费
- **分区分配**: 支持手动或自动分配分区

**消费者配置** (ConsumerConfig):

| 配置项 | 类型 | 默认值 | 说明 |
|--------|------|--------|------|
| `groupId` | `std::string` | - | 消费者组ID |
| `clientId` | `std::string` | 自动生成 | 客户端标识 |
| `autoOffsetReset` | `OffsetResetStrategy` | `LATEST` | 偏移量重置策略 |
| `enableAutoCommit` | `bool` | true | 是否自动提交 |
| `autoCommitIntervalMs` | `int64_t` | 5000ms | 自动提交间隔 |
| `maxPollRecords` | `size_t` | 500 | 每次轮询最大记录数 |

### 4. 消息过滤系统

消息过滤系统支持多种过滤方式：

#### 过滤器类型

| 过滤器 | 类名 | 说明 |
|--------|------|------|
| **优先级过滤** | `PriorityFilter` | 按消息优先级过滤 |
| **属性过滤** | `PropertyFilter` | 按消息自定义属性过滤 |
| **主题过滤** | `TopicFilter` | 按消息主题过滤 |
| **内容过滤** | `BodyFilter` | 按消息体内容过滤 |
| **复合过滤** | `CompositeFilter` | 组合多个过滤器（AND/OR/NOT） |
| **过滤器链** | `FilterChain` | 按顺序执行多个过滤器 |
| **Lambda过滤** | `LambdaFilter` | 使用自定义Lambda表达式 |

#### 过滤操作符 (FilterOperator)

```cpp
enum class FilterOperator : int {
    EQUALS = 0,        // 等于
    NOT_EQUALS = 1,     // 不等于
    GREATER_THAN = 2,   // 大于
    LESS_THAN = 3,      // 小于
    GREATER_EQUAL = 4,  // 大于等于
    LESS_EQUAL = 5,     // 小于等于
    CONTAINS = 6,       // 包含
    STARTS_WITH = 7,    // 开头
    ENDS_WITH = 8,      // 结尾
    MATCHES = 9,        // 正则匹配
    EXISTS = 10,        // 存在
    NOT_EXISTS = 11     // 不存在
};
```

### 5. 持久化系统

#### 预写日志 (WAL)

WAL（Write-Ahead Log）是消息持久化的核心机制：

- **原子写入**: 所有消息操作在执行前先写入WAL
- **崩溃恢复**: 系统崩溃后通过重放WAL恢复状态
- **检查点**: 定期创建检查点减少恢复时间
- **文件滚动**: 支持日志文件滚动，避免单个文件过大

#### 消息存储 (MessageStore)

消息存储采用段存储机制：

- **分段存储**: 消息被分成多个段（Segment）
- **索引管理**: 为每个段维护索引，支持快速查找
- **消息检索**: 支持按偏移量、时间戳、消息ID检索
- **过期清理**: 自动清理过期消息

### 6. 权限管理系统

#### 用户角色 (UserRole)

系统定义了7级用户角色，权限从低到高：

| 角色 | 值 | 说明 |
|------|-----|------|
| **GUEST** | 0 | 访客：最低权限，只能查看公开信息 |
| **VIEWER** | 1 | 观察者：可以查看系统状态和统计 |
| **CONSUMER** | 2 | 消费者：可以消费消息 |
| **PRODUCER** | 3 | 生产者：可以发布消息 |
| **OPERATOR** | 4 | 操作员：可以管理主题和队列 |
| **ADMIN** | 5 | 管理员：可以管理用户和权限 |
| **SUPER_ADMIN** | 6 | 超级管理员：拥有所有权限 |

#### 权限枚举 (Permission)

系统定义了细粒度的权限控制：

```cpp
enum class Permission : int {
    // 消息相关
    MESSAGE_PUBLISH = 0,      // 发布消息
    MESSAGE_CONSUME = 1,      // 消费消息
    MESSAGE_ACK = 2,          // 确认消息
    MESSAGE_SEARCH = 3,       // 搜索消息
    
    // 主题相关
    TOPIC_CREATE = 10,        // 创建主题
    TOPIC_DELETE = 11,        // 删除主题
    TOPIC_READ = 12,          // 读取主题信息
    TOPIC_WRITE = 13,         // 写入主题
    TOPIC_CONFIG = 14,        // 配置主题
    
    // 用户管理
    USER_CREATE = 30,         // 创建用户
    USER_DELETE = 31,         // 删除用户
    USER_READ = 32,           // 读取用户信息
    USER_UPDATE = 33,         // 更新用户信息
    USER_PERMISSION = 34,     // 管理用户权限
    
    // 系统管理
    SYSTEM_MONITOR = 40,      // 系统监控
    SYSTEM_CONFIG = 41,       // 系统配置
    SYSTEM_SHUTDOWN = 42,     // 系统关闭
    SYSTEM_BACKUP = 43,       // 系统备份
    
    // 死信队列
    DLQ_READ = 50,            // 读取死信队列
    DLQ_WRITE = 51,           // 写入死信队列
    DLQ_CONFIG = 52           // 配置死信队列
};
```

#### 默认用户

| 用户名 | 密码 | 角色 | 说明 |
|--------|------|------|------|
| `admin` | `admin123` | SUPER_ADMIN | 超级管理员 |
| `guest` | `guest` | GUEST | 访客用户 |

### 7. 监控与日志系统

#### 状态监控 (StatusMonitor)

状态监控器负责收集系统指标和管理告警：

**支持的指标类型**:

| 指标类型 | 说明 |
|----------|------|
| **COUNTER** | 计数器（单调递增） |
| **GAUGE** | 仪表（可增可减） |
| **TIMER** | 计时器 |
| **HISTOGRAM** | 直方图 |

**内置指标**:

| 指标名 | 类型 | 说明 |
|--------|------|------|
| `messages.total` | GAUGE | 总消息数 |
| `messages.published` | COUNTER | 已发布消息数 |
| `messages.consumed` | COUNTER | 已消费消息数 |
| `messages.dead_letter` | COUNTER | 死信消息数 |
| `latency.publish` | TIMER | 发布延迟 |
| `latency.consume` | TIMER | 消费延迟 |
| `connections.active` | GAUGE | 活跃连接数 |
| `consumers.active` | GAUGE | 活跃消费者数 |
| `producers.active` | GAUGE | 活跃生产者数 |

**系统状态**:

```cpp
enum class SystemStatus : int {
    UNKNOWN = 0,    // 未知状态
    HEALTHY = 1,    // 健康状态
    DEGRADED = 2,   // 降级状态
    CRITICAL = 3,   // 临界状态
    DOWN = 4        // 停机状态
};
```

#### 日志记录 (Logger)

日志系统支持以下特性：

**日志级别**:

| 级别 | 值 | 说明 |
|------|-----|------|
| **TRACE** | 0 | 最详细的调试信息 |
| **DEBUG** | 1 | 调试信息 |
| **INFO** | 2 | 一般信息 |
| **WARN** | 3 | 警告信息 |
| **ERROR** | 4 | 错误信息 |
| **FATAL** | 5 | 致命错误 |
| **OFF** | 6 | 关闭日志 |

**输出目标**:

- **控制台输出**: 支持彩色输出（ANSI颜色代码）
- **文件输出**: 支持文件滚动，可配置最大文件大小和备份数量

**日志配置** (LoggerConfig):

| 配置项 | 类型 | 默认值 | 说明 |
|--------|------|--------|------|
| `minLevel` | `LogLevel` | `INFO` | 最小日志级别 |
| `enableConsoleOutput` | `bool` | true | 启用控制台输出 |
| `enableFileOutput` | `bool` | true | 启用文件输出 |
| `logDir` | `std::string` | `./logs` | 日志目录 |
| `logFileName` | `std::string` | `mq.log` | 日志文件名 |
| `maxFileSize` | `int64_t` | 100MB | 最大文件大小 |
| `maxBackupFiles` | `int` | 10 | 最大备份文件数 |
| `enableAsyncLogging` | `bool` | true | 启用异步日志 |

**日志宏**:

```cpp
// 基础日志宏
LOG_TRACE("trace message");
LOG_DEBUG("debug message");
LOG_INFO("info message");
LOG_WARN("warn message");
LOG_ERROR("error message");
LOG_FATAL("fatal message");

// 格式化日志宏
LOG_INFO_FMT("User %s logged in, count: %d", username, count);
LOG_ERROR_FMT("Failed to connect: %s, error code: %d", errorMsg, errorCode);
```

---

## 示例程序

项目提供了多个示例程序，展示不同的使用场景：

| 示例程序 | 说明 |
|----------|------|
| **basic_example** | 基础发布订阅示例 |
| **pubsub_example** | 发布订阅模式示例（多消费者组） |
| **concurrent_example** | 并发消费和消息过滤示例 |
| **full_example** | 完整功能示例（权限、监控等） |

### 运行示例

```bash
# 基础示例
./basic_example

# 发布订阅示例
./pubsub_example

# 并发示例
./concurrent_example

# 完整示例
./full_example
```

---

## 测试

项目包含核心功能测试，覆盖以下模块：

| 测试模块 | 测试内容 |
|----------|----------|
| **Message** | 基本功能、序列化、重试机制、过期机制、优先级比较 |
| **Broker** | 初始化、主题管理、消息流 |
| **Producer** | 基本功能、发送消息 |
| **Consumer** | 基本功能、轮询消息 |
| **MessageFilter** | 优先级过滤、属性过滤、复合过滤 |
| **User** | 基本功能、权限检查 |
| **PermissionManager** | 认证、授权 |

### 运行测试

```bash
# Windows
.\Release\core_tests.exe

# Linux/macOS
./core_tests
```

### 测试输出示例

```
============================================================
    高性能消息队列系统 - 核心功能测试
============================================================

------------------------------------------------------------
  Message类测试
------------------------------------------------------------

[测试] Message - 基本功能 ... 通过
[测试] Message - 序列化和反序列化 ... 通过
[测试] Message - 重试机制 ... 通过
[测试] Message - 过期机制 ... 通过
[测试] Message - 优先级比较 ... 通过

...

============================================================
  测试总结
============================================================

  总测试数: 20
  通过:     20
  失败:     0

  所有测试通过!
```

---

## 设计特点

### 高性能设计

1. **零拷贝**: 使用智能指针和引用计数减少内存拷贝
2. **异步处理**: 日志、持久化等操作采用异步处理
3. **批量操作**: 支持批量发布和批量消费，减少系统调用
4. **无锁设计**: 关键路径采用原子操作，减少锁竞争

### 可扩展性设计

1. **模块化架构**: 各模块独立，易于维护和扩展
2. **接口抽象**: 核心组件使用接口抽象，易于替换实现
3. **配置驱动**: 关键参数可通过配置调整，无需修改代码
4. **插件化**: 过滤器、处理器等支持插件化扩展

### 可靠性设计

1. **WAL预写日志**: 确保消息不丢失
2. **重试机制**: 消费失败自动重试
3. **死信队列**: 无法处理的消息进入死信队列
4. **幂等性**: 支持幂等生产者和消费者

---

## 性能优化建议

### 1. 批量操作

- 使用批量发送和批量消费提高吞吐量
- 适当调整`lingerMs`和`batchSize`参数

```cpp
ProducerConfig config;
config.lingerMs = 10;        // 延迟10ms发送，等待更多消息
config.batchSize = 64 * 1024; // 64KB批量大小
```

### 2. 消费者配置

- 增加`maxPollRecords`提高单次轮询数量
- 适当调整`fetchMinBytes`和`fetchMaxWaitMs`

```cpp
ConsumerConfig config;
config.maxPollRecords = 1000;     // 每次最多消费1000条
config.fetchMinBytes = 1024;      // 至少等待1KB数据
config.fetchMaxWaitMs = 500;      // 最多等待500ms
```

### 3. 异步日志

- 启用异步日志减少主线程阻塞
- 适当调整异步队列大小

```cpp
LoggerConfig config;
config.enableAsyncLogging = true;  // 启用异步日志
config.asyncQueueSize = 10000;     // 队列大小
```

### 4. 连接池

- 复用生产者和消费者实例，避免频繁创建销毁
- 使用连接池管理多个连接

---

## 常见问题

### Q1: 如何选择消息优先级？

**A**: 根据业务重要性选择：

- **HIGHEST (9)**: 关键业务消息（如订单支付）
- **HIGH (7)**: 重要业务消息（如用户通知）
- **NORMAL (5)**: 普通业务消息（默认）
- **LOW (2)**: 低优先级消息（如日志收集）
- **LOWEST (0)**: 非关键消息（如统计上报）

### Q2: 消费者组和广播模式的区别？

**A**:

- **同一消费者组**: 消息负载均衡，每条消息只被一个消费者消费
- **不同消费者组**: 每个消费者组独立消费所有消息，实现广播效果

```cpp
// 负载均衡模式：同一消费者组
ConsumerConfig c1, c2;
c1.groupId = "group1";
c2.groupId = "group1";  // 同一组，负载均衡

// 广播模式：不同消费者组
ConsumerConfig c3, c4;
c3.groupId = "group1";
c4.groupId = "group2";  // 不同组，各自消费所有消息
```

### Q3: 如何保证消息不丢失？

**A**: 从以下几个方面保证：

1. **持久化**: 启用WAL预写日志
2. **确认机制**: 使用手动确认，消费成功后再提交偏移量
3. **重试机制**: 配置合理的重试次数
4. **死信队列**: 无法处理的消息进入死信队列，不影响其他消息

```cpp
// 手动确认模式
ConsumerConfig config;
config.enableAutoCommit = false;  // 禁用自动提交

// 消费后手动确认
auto records = consumer.poll(1000);
for (const auto& record : records) {
    if (processSuccessfully(record)) {
        consumer.commitSync();  // 处理成功，提交偏移量
    } else {
        // 处理失败，消息会被重新消费
    }
}
```

### Q4: 如何实现消息过滤？

**A**: 使用消息过滤器：

```cpp
// 方式1：按优先级过滤
auto priorityFilter = std::make_shared<PriorityFilter>(
    MessagePriority::HIGH, 
    MessagePriority::HIGHEST
);

// 方式2：按属性过滤
auto propertyFilter = std::make_shared<PropertyFilter>(
    "type", 
    FilterOperator::EQUALS, 
    "important"
);

// 方式3：复合过滤
auto composite = std::make_shared<CompositeFilter>(FilterLogic::AND);
composite->addFilter(priorityFilter);
composite->addFilter(propertyFilter);

// 应用过滤器
consumer.setFilter(composite);
```

### Q5: 权限系统如何使用？

**A**:

1. **创建用户**:

```cpp
UserConfig config;
config.username = "myuser";
config.role = UserRole::PRODUCER;
config.email = "myuser@example.com";

PermissionManager& auth = PermissionManager::getInstance();
auth.createUser(config);

// 设置密码
UserPtr user = auth.getUser("myuser");
user->setPassword("mypassword");

// 限制只能访问特定主题
user->addAllowedTopic("allowed.topic");
```

2. **用户登录**:

```cpp
AuthenticationResult result = auth.login("myuser", "mypassword");
if (result.isSuccess()) {
    std::string token = result.token;
    // 使用token进行后续操作
}
```

3. **权限检查**:

```cpp
// 检查是否可以发布消息
AuthorizationResult perm = auth.canPublish(token, "my.topic");
if (perm.allowed) {
    // 允许发布
}
```

---

## 版本历史

| 版本 | 日期 | 说明 |
|------|------|------|
| 1.0.0 | 2026-04-29 | 初始版本，完整功能实现 |

---

## 许可证

本项目采用 MIT 许可证，详见 LICENSE 文件。

---

## 贡献

欢迎提交 Issue 和 Pull Request！

---

## 联系方式

如有问题或建议，请通过以下方式联系：

- 提交 Issue
- 发送 Pull Request

---

**享受高性能消息队列系统！** 🚀