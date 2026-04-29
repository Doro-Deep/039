/**
 * @file Consumer.h
 * @brief 高性能消息队列系统 - 消费者定义
 * 
 * 本文件定义了消息消费者系统：
 * - Consumer: 消息消费者类
 * - ConsumerConfig: 消费者配置结构
 * - ConsumerRecord: 消费者记录结构
 * 
 * 消费者负责从消息队列系统消费消息。
 * 
 * @author High Performance MQ Team
 * @version 1.0
 * @date 2026-04-29
 */

#ifndef CONSUMER_H
#define CONSUMER_H

#include "Message.h"
#include "Broker.h"
#include "MessageFilter.h"
#include <string>
#include <vector>
#include <unordered_map>
#include <unordered_set>
#include <mutex>
#include <memory>
#include <atomic>
#include <functional>
#include <chrono>

namespace mq {

// 前向声明
class ConsumerGroup;

/**
 * @enum OffsetResetStrategy
 * @brief 偏移量重置策略
 */
enum class OffsetResetStrategy : int {
    EARLIEST = 0,        ///< 从最早的消息开始
    LATEST = 1,           ///< 从最新的消息开始
    NONE = 2              ///< 不重置，抛出异常
};

/**
 * @enum ConsumerState
 * @brief 消费者状态
 */
enum class ConsumerState : int {
    UNINITIALIZED = 0,    ///< 未初始化
    RUNNING = 1,           ///< 运行中
    PAUSED = 2,            ///< 已暂停
    STOPPED = 3            ///< 已停止
};

/**
 * @struct ConsumerRecord
 * @brief 消费者记录结构
 * 
 * 表示从队列消费的消息记录，包含额外的消费元数据。
 */
struct ConsumerRecord {
    std::string topic;                  ///< 主题
    int partition;                       ///< 分区
    int64_t offset;                      ///< 偏移量
    int64_t timestamp;                  ///< 时间戳
    MessagePtr message;                 ///< 消息指针
    std::string key;                     ///< 消息键（从属性中提取）
    std::string value;                   ///< 消息值
    int serializedValueSize;             ///< 序列化值大小
    int serializedKeySize;               ///< 序列化键大小
    std::unordered_map<std::string, std::string> headers;  ///< 消息头
    
    /**
     * @brief 默认构造函数
     */
    ConsumerRecord()
        : partition(-1)
        , offset(-1)
        , timestamp(-1)
        , serializedValueSize(0)
        , serializedKeySize(0)
    {}
    
    /**
     * @brief 从消息构造
     * @param msg 消息指针
     */
    explicit ConsumerRecord(MessagePtr msg)
        : message(msg)
        , partition(-1)
        , offset(-1)
        , serializedValueSize(0)
        , serializedKeySize(0) {
        if (msg) {
            topic = msg->getTopic();
            timestamp = msg->getTimestamp();
            value = msg->getBody();
            serializedValueSize = static_cast<int>(msg->getBodySize());
            key = msg->getProperty("key");
        }
    }
};

/**
 * @struct ConsumerConfig
 * @brief 消费者配置结构
 */
struct ConsumerConfig {
    std::string groupId;                      ///< 消费者组ID
    std::string clientId;                     ///< 客户端ID
    OffsetResetStrategy autoOffsetReset;       ///< 自动偏移量重置策略
    bool enableAutoCommit;                     ///< 是否自动提交偏移量
    int64_t autoCommitIntervalMs;             ///< 自动提交间隔
    int64_t sessionTimeoutMs;                  ///< 会话超时时间
    int64_t heartbeatIntervalMs;               ///< 心跳间隔
    int64_t maxPollIntervalMs;                 ///< 最大轮询间隔
    size_t maxPollRecords;                     ///< 每次轮询最大记录数
    int64_t fetchMinBytes;                     ///< 拉取最小字节数
    int64_t fetchMaxBytes;                     ///< 拉取最大字节数
    int64_t fetchMaxWaitMs;                   ///< 拉取最大等待时间
    bool enableAutoOffsetStore;                 ///< 是否自动存储偏移量
    std::string isolationLevel;                 ///< 隔离级别
    
    /**
     * @brief 默认构造函数
     */
    ConsumerConfig()
        : autoOffsetReset(OffsetResetStrategy::LATEST)
        , enableAutoCommit(true)
        , autoCommitIntervalMs(5000)
        , sessionTimeoutMs(10000)
        , heartbeatIntervalMs(3000)
        , maxPollIntervalMs(300000)
        , maxPollRecords(500)
        , fetchMinBytes(1)
        , fetchMaxBytes(50 * 1024 * 1024)  // 50MB
        , fetchMaxWaitMs(500)
        , enableAutoOffsetStore(true)
        , isolationLevel("read_uncommitted")
    {
        // 生成默认clientId
        clientId = "consumer-" + std::to_string(
            std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::system_clock::now().time_since_epoch()
            ).count()
        );
    }
};

/**
 * @class ConsumerRebalanceListener
 * @brief 消费者重平衡监听器接口
 */
class ConsumerRebalanceListener {
public:
    virtual ~ConsumerRebalanceListener() = default;
    
    /**
     * @brief 分区分配回调
     * @param partitions 分配的分区
     */
    virtual void onPartitionsAssigned(const std::vector<std::pair<std::string, int>>& partitions) = 0;
    
    /**
     * @brief 分区撤销回调
     * @param partitions 撤销的分区
     */
    virtual void onPartitionsRevoked(const std::vector<std::pair<std::string, int>>& partitions) = 0;
};

/**
 * @class Consumer
 * @brief 消息消费者类
 * 
 * Consumer负责从消息队列系统消费消息。
 * 支持订阅主题、轮询消息、提交偏移量等操作。
 * 
 * @note Consumer不是线程安全的，不应该在多线程环境中共享。
 */
class Consumer {
public:
    /**
     * @brief 构造函数
     * @param config 消费者配置
     */
    explicit Consumer(const ConsumerConfig& config = ConsumerConfig());
    
    /**
     * @brief 析构函数
     */
    ~Consumer();
    
    /**
     * @brief 初始化消费者
     * @return true 如果初始化成功；false 否则
     */
    bool initialize();
    
    /**
     * @brief 初始化消费者（带Broker配置）
     * @param brokerConfig Broker配置，用于初始化Broker（如果尚未初始化）
     * @return true 如果初始化成功；false 否则
     */
    bool initialize(const BrokerConfig& brokerConfig);
    
    /**
     * @brief 关闭消费者
     */
    void close();
    
    /**
     * @brief 订阅主题
     * @param topic 主题名称
     */
    void subscribe(const std::string& topic);
    
    /**
     * @brief 批量订阅主题
     * @param topics 主题名称列表
     */
    void subscribe(const std::vector<std::string>& topics);
    
    /**
     * @brief 订阅主题（带重平衡监听器）
     * @param topics 主题名称列表
     * @param listener 重平衡监听器
     */
    void subscribe(const std::vector<std::string>& topics, 
                    std::shared_ptr<ConsumerRebalanceListener> listener);
    
    /**
     * @brief 取消订阅所有主题
     */
    void unsubscribe();
    
    /**
     * @brief 分配分区
     * @param partitions 分区列表（主题-分区对）
     */
    void assign(const std::vector<std::pair<std::string, int>>& partitions);
    
    /**
     * @brief 轮询消息
     * @param timeout 超时时间（毫秒）
     * @return 消费者记录列表
     */
    std::vector<ConsumerRecord> poll(int64_t timeout);
    
    /**
     * @brief 消费单条消息（阻塞）
     * @param timeout 超时时间（毫秒）
     * @return 消费者记录，如果超时则返回空记录
     */
    ConsumerRecord consume(int64_t timeout = 0);
    
    /**
     * @brief 同步提交偏移量
     */
    void commitSync();
    
    /**
     * @brief 同步提交偏移量（指定偏移量）
     * @param offsets 偏移量映射（主题->分区->偏移量）
     */
    void commitSync(const std::unordered_map<std::string, std::unordered_map<int, int64_t>>& offsets);
    
    /**
     * @brief 异步提交偏移量
     */
    void commitAsync();
    
    /**
     * @brief 异步提交偏移量（带回调）
     * @param callback 回调函数
     */
    void commitAsync(std::function<void(const std::unordered_map<std::string, 
                          std::unordered_map<int, int64_t>>&, 
                          const std::string&)> callback);
    
    /**
     * @brief  seek到指定偏移量
     * @param topic 主题
     * @param partition 分区
     * @param offset 偏移量
     */
    void seek(const std::string& topic, int partition, int64_t offset);
    
    /**
     * @brief seek到分区的起始位置
     * @param topic 主题
     * @param partition 分区
     */
    void seekToBeginning(const std::string& topic, int partition);
    
    /**
     * @brief seek到分区的末尾位置
     * @param topic 主题
     * @param partition 分区
     */
    void seekToEnd(const std::string& topic, int partition);
    
    /**
     * @brief 获取当前位置
     * @param topic 主题
     * @param partition 分区
     * @return 当前偏移量
     */
    int64_t position(const std::string& topic, int partition);
    
    /**
     * @brief 获取已提交的偏移量
     * @param topic 主题
     * @param partition 分区
     * @param timeout 超时时间
     * @return 已提交的偏移量
     */
    int64_t committed(const std::string& topic, int partition, int64_t timeout);
    
    /**
     * @brief 暂停消费
     * @param partitions 分区列表
     */
    void pause(const std::vector<std::pair<std::string, int>>& partitions);
    
    /**
     * @brief 恢复消费
     * @param partitions 分区列表
     */
    void resume(const std::vector<std::pair<std::string, int>>& partitions);
    
    /**
     * @brief 获取已暂停的分区
     * @return 已暂停的分区列表
     */
    std::vector<std::pair<std::string, int>> paused();
    
    /**
     * @brief 设置消息过滤器
     * @param filter 消息过滤器
     */
    void setFilter(MessageFilterPtr filter);
    
    /**
     * @brief 获取订阅的主题
     * @return 订阅的主题集合
     */
    std::unordered_set<std::string> subscription() const;
    
    /**
     * @brief 获取分配的分区
     * @return 分配的分区列表
     */
    std::vector<std::pair<std::string, int>> assignment() const;
    
    /**
     * @brief 获取消费者配置
     * @return 消费者配置的常量引用
     */
    const ConsumerConfig& getConfig() const { return m_config; }
    
    /**
     * @brief 获取消费者状态
     * @return 消费者状态
     */
    ConsumerState getState() const { return m_state.load(); }
    
    /**
     * @brief 获取已消费消息数
     * @return 已消费消息总数
     */
    uint64_t getConsumedCount() const { return m_consumedCount.load(); }
    
    /**
     * @brief 获取已提交消息数
     * @return 已提交消息总数
     */
    uint64_t getCommittedCount() const { return m_committedCount.load(); }
    
    /**
     * @brief 检查是否已初始化
     * @return true 如果已初始化；false 否则
     */
    bool isInitialized() const { return m_state.load() != ConsumerState::UNINITIALIZED; }
    
    /**
     * @brief 禁用拷贝构造函数
     */
    Consumer(const Consumer&) = delete;
    
    /**
     * @brief 禁用拷贝赋值运算符
     */
    Consumer& operator=(const Consumer&) = delete;

private:
    /**
     * @brief 处理单个消息
     * @param message 消息
     * @return 消费者记录
     */
    ConsumerRecord processMessage(MessagePtr message);
    
    /**
     * @brief 检查消息是否应该被过滤
     * @param message 消息
     * @return true 如果应该过滤；false 否则
     */
    bool shouldFilter(MessagePtr message);
    
    /**
     * @brief 自动提交偏移量
     */
    void maybeAutoCommit();
    
    ConsumerConfig m_config;                              ///< 消费者配置
    Broker* m_broker;                                    ///< Broker指针
    
    std::atomic<ConsumerState> m_state{ConsumerState::UNINITIALIZED};  ///< 消费者状态
    
    std::unordered_set<std::string> m_subscribedTopics;  ///< 订阅的主题
    std::vector<std::pair<std::string, int>> m_assignedPartitions;  ///< 分配的分区
    std::vector<std::pair<std::string, int>> m_pausedPartitions;   ///< 暂停的分区
    
    std::unordered_map<std::string, std::unordered_map<int, int64_t>> m_position;   ///< 当前位置
    std::unordered_map<std::string, std::unordered_map<int, int64_t>> m_committed;  ///< 已提交的偏移量
    
    MessageFilterPtr m_filter;                           ///< 消息过滤器
    std::shared_ptr<ConsumerRebalanceListener> m_rebalanceListener;  ///< 重平衡监听器
    
    std::atomic<uint64_t> m_consumedCount{0};          ///< 已消费计数
    std::atomic<uint64_t> m_committedCount{0};         ///< 已提交计数
    
    int64_t m_lastAutoCommitTime{0};                    ///< 上次自动提交时间
    
    mutable std::mutex m_mutex;                          ///< 互斥锁
};

/**
 * @brief 消费者指针类型定义
 */
using ConsumerPtr = std::shared_ptr<Consumer>;

} // namespace mq

#endif // CONSUMER_H
