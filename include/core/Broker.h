/**
 * @file Broker.h
 * @brief 高性能消息队列系统 - Broker核心类定义
 * 
 * 本文件定义了消息队列系统的核心Broker类：
 * - Broker: 消息中间件核心调度类
 * - BrokerConfig: Broker配置结构
 * 
 * Broker是整个消息队列系统的核心，负责：
 * 1. 管理主题和队列
 * 2. 协调生产者和消费者
 * 3. 消息路由和分发
 * 4. 死信队列管理
 * 
 * @author High Performance MQ Team
 * @version 1.0
 * @date 2026-04-29
 */

#ifndef BROKER_H
#define BROKER_H

#include "Message.h"
#include "Topic.h"
#include "Queue.h"
#include "persistence/OffsetStore.h"
#include <string>
#include <unordered_map>
#include <vector>
#include <mutex>
#include <memory>
#include <atomic>
#include <thread>
#include <condition_variable>

namespace mq {

/**
 * @struct BrokerConfig
 * @brief Broker配置结构
 */
struct BrokerConfig {
    std::string brokerId;                  ///< Broker唯一标识
    int port;                               ///< 监听端口
    int maxConnections;                     ///< 最大连接数
    int64_t maxMemoryBytes;                 ///< 最大内存使用量（字节）
    std::string dataDir;                    ///< 数据目录
    std::string logDir;                     ///< 日志目录
    bool enablePersistence;                  ///< 是否启用持久化
    bool enableDeadLetterQueue;              ///< 是否启用死信队列
    std::string deadLetterQueueName;         ///< 死信队列名称
    int deadLetterMaxRetry;                  ///< 死信最大重试次数
    bool enableAutoCreateTopic;              ///< 是否自动创建主题
    bool enableAutoCreateQueue;              ///< 是否自动创建队列
    
    /**
     * @brief 默认构造函数
     */
    BrokerConfig()
        : port(9092)
        , maxConnections(1000)
        , maxMemoryBytes(1LL * 1024 * 1024 * 1024)  // 1GB
        , dataDir("./data")
        , logDir("./logs")
        , enablePersistence(true)
        , enableDeadLetterQueue(true)
        , deadLetterQueueName("__dead_letter_queue")
        , deadLetterMaxRetry(3)
        , enableAutoCreateTopic(true)
        , enableAutoCreateQueue(true)
    {
        // 生成默认brokerId
        brokerId = "broker-" + std::to_string(
            std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::system_clock::now().time_since_epoch()
            ).count()
        );
    }
};

/**
 * @class Broker
 * @brief 消息中间件核心类
 * 
 * Broker是整个消息队列系统的核心调度中心，负责管理所有的主题、队列、
 * 生产者和消费者。它提供了统一的接口来发布和消费消息。
 * 
 * @note Broker是单例模式，整个系统中只有一个Broker实例。
 */
class Broker {
public:
    /**
     * @brief 获取Broker单例实例
     * @return Broker引用
     */
    static Broker& getInstance();
    
    /**
     * @brief 初始化Broker
     * @param config Broker配置
     * @return true 如果初始化成功；false 否则
     */
    bool initialize(const BrokerConfig& config = BrokerConfig());
    
    /**
     * @brief 启动Broker
     * @return true 如果启动成功；false 否则
     */
    bool start();
    
    /**
     * @brief 停止Broker
     */
    void stop();
    
    /**
     * @brief 检查Broker是否正在运行
     * @return true 如果正在运行；false 否则
     */
    bool isRunning() const { return m_isRunning.load(); }
    
    // ==================== 主题管理 ====================
    
    /**
     * @brief 创建主题
     * @param name 主题名称
     * @param config 主题配置（可选）
     * @return true 如果创建成功；false 否则
     */
    bool createTopic(const std::string& name, const TopicConfig& config = TopicConfig());
    
    /**
     * @brief 删除主题
     * @param name 主题名称
     * @return true 如果删除成功；false 否则
     */
    bool deleteTopic(const std::string& name);
    
    /**
     * @brief 检查主题是否存在
     * @param name 主题名称
     * @return true 如果存在；false 否则
     */
    bool hasTopic(const std::string& name) const;
    
    /**
     * @brief 获取主题
     * @param name 主题名称
     * @return 主题指针，如果不存在则返回nullptr
     */
    TopicPtr getTopic(const std::string& name);
    
    /**
     * @brief 获取所有主题名称
     * @return 主题名称列表
     */
    std::vector<std::string> getTopicNames() const;
    
    /**
     * @brief 获取主题数量
     * @return 主题数量
     */
    size_t getTopicCount() const;
    
    // ==================== 队列管理 ====================
    
    /**
     * @brief 创建队列
     * @param name 队列名称
     * @param config 队列配置（可选）
     * @return true 如果创建成功；false 否则
     */
    bool createQueue(const std::string& name, const QueueConfig& config = QueueConfig());
    
    /**
     * @brief 删除队列
     * @param name 队列名称
     * @return true 如果删除成功；false 否则
     */
    bool deleteQueue(const std::string& name);
    
    /**
     * @brief 检查队列是否存在
     * @param name 队列名称
     * @return true 如果存在；false 否则
     */
    bool hasQueue(const std::string& name) const;
    
    /**
     * @brief 获取队列
     * @param name 队列名称
     * @return 队列指针，如果不存在则返回nullptr
     */
    QueuePtr getQueue(const std::string& name);
    
    /**
     * @brief 获取所有队列名称
     * @return 队列名称列表
     */
    std::vector<std::string> getQueueNames() const;
    
    /**
     * @brief 获取队列数量
     * @return 队列数量
     */
    size_t getQueueCount() const;
    
    // ==================== 消息发布 ====================
    
    /**
     * @brief 发布消息到主题
     * @param topicName 主题名称
     * @param message 消息
     * @return true 如果发布成功；false 否则
     */
    bool publish(const std::string& topicName, MessagePtr message);
    
    /**
     * @brief 发布消息到主题（便捷方法）
     * @param topicName 主题名称
     * @param body 消息内容
     * @param priority 消息优先级
     * @return true 如果发布成功；false 否则
     */
    bool publish(const std::string& topicName, const std::string& body,
                 MessagePriority priority = MessagePriority::NORMAL);
    
    /**
     * @brief 批量发布消息
     * @param topicName 主题名称
     * @param messages 消息列表
     * @return 成功发布的消息数量
     */
    size_t publishBatch(const std::string& topicName, const std::vector<MessagePtr>& messages);
    
    // ==================== 消息消费 ====================
    
    /**
     * @brief 从主题消费消息（非阻塞）
     * @param topicName 主题名称
     * @param partition 分区号（-1表示任意分区）
     * @return 消息指针，如果没有消息则返回nullptr
     */
    MessagePtr consume(const std::string& topicName, int partition = -1);
    
    /**
     * @brief 从主题消费消息（阻塞）
     * @param topicName 主题名称
     * @param timeout 超时时间（毫秒），0表示无限等待
     * @param partition 分区号（-1表示任意分区）
     * @return 消息指针，如果超时则返回nullptr
     */
    MessagePtr consumeBlocking(const std::string& topicName, int64_t timeout = 0, int partition = -1);
    
    /**
     * @brief 批量消费消息
     * @param topicName 主题名称
     * @param maxMessages 最大消息数量
     * @param timeout 超时时间（毫秒）
     * @return 消息列表
     */
    std::vector<MessagePtr> consumeBatch(const std::string& topicName, 
                                           size_t maxMessages, 
                                           int64_t timeout = 0);
    
    // ==================== 消息确认 ====================
    
    /**
     * @brief 确认消息消费成功
     * @param messageId 消息ID
     * @param topicName 主题名称（可选）
     * @return true 如果确认成功；false 否则
     */
    bool acknowledge(const std::string& messageId, const std::string& topicName = "");
    
    /**
     * @brief 拒绝消息（消费失败）
     * @param messageId 消息ID
     * @param requeue 是否重新入队
     * @param topicName 主题名称（可选）
     * @return true 如果操作成功；false 否则
     */
    bool reject(const std::string& messageId, bool requeue = false, const std::string& topicName = "");
    
    // ==================== 死信队列管理 ====================
    
    /**
     * @brief 获取死信队列
     * @return 死信队列指针
     */
    std::shared_ptr<DeadLetterQueue> getDeadLetterQueue();
    
    /**
     * @brief 将消息移到死信队列
     * @param message 消息
     * @param reason 死信原因
     * @param originalTopic 原始主题
     * @param errorMessage 错误信息
     * @return true 如果成功；false 否则
     */
    bool moveToDeadLetterQueue(MessagePtr message, 
                                DeadLetterQueue::DeadLetterReason reason,
                                const std::string& originalTopic,
                                const std::string& errorMessage = "");
    
    // ==================== 统计信息 ====================
    
    /**
     * @brief 获取总消息数
     * @return 所有主题中的消息总数
     */
    uint64_t getTotalMessageCount() const;
    
    /**
     * @brief 获取总入队消息数
     * @return 历史入队消息总数
     */
    uint64_t getTotalEnqueueCount() const;
    
    /**
     * @brief 获取总出队消息数
     * @return 历史出队消息总数
     */
    uint64_t getTotalDequeueCount() const;
    
    /**
     * @brief 获取Broker配置
     * @return Broker配置的常量引用
     */
    const BrokerConfig& getConfig() const { return m_config; }
    
    // ==================== 偏移量管理 ====================
    
    /**
     * @brief 获取消费者组的偏移量
     * @param groupId 消费者组ID
     * @param topic 主题名称
     * @param partition 分区号
     * @return 偏移量值，如果不存在则返回-1
     */
    int64_t getOffset(const std::string& groupId, 
                       const std::string& topic, 
                       int partition);
    
    /**
     * @brief 提交消费者组的偏移量
     * @param groupId 消费者组ID
     * @param topic 主题名称
     * @param partition 分区号
     * @param offset 偏移量值
     * @return true 如果提交成功；false 否则
     */
    bool commitOffset(const std::string& groupId,
                       const std::string& topic,
                       int partition,
                       int64_t offset);
    
    /**
     * @brief 获取主题分区的起始偏移量
     * @param topic 主题名称
     * @param partition 分区号
     * @return 起始偏移量
     */
    int64_t getPartitionStartOffset(const std::string& topic, int partition);
    
    /**
     * @brief 获取主题分区的末尾偏移量
     * @param topic 主题名称
     * @param partition 分区号
     * @return 末尾偏移量
     */
    int64_t getPartitionEndOffset(const std::string& topic, int partition);
    
    /**
     * @brief 获取主题分区的当前读偏移量
     * @param topic 主题名称
     * @param partition 分区号
     * @return 当前读偏移量
     */
    int64_t getPartitionReadOffset(const std::string& topic, int partition);
    
    /**
     * @brief 获取消费者组的所有偏移量
     * @param groupId 消费者组ID
     * @return 偏移量条目列表
     */
    std::vector<OffsetEntry> getGroupOffsets(const std::string& groupId);
    
    /**
     * @brief 刷新偏移量到持久化存储
     * @return true 如果刷新成功；false 否则
     */
    bool flushOffsets();
    
    /**
     * @brief 禁用拷贝构造函数
     */
    Broker(const Broker&) = delete;
    
    /**
     * @brief 禁用拷贝赋值运算符
     */
    Broker& operator=(const Broker&) = delete;

private:
    /**
     * @brief 构造函数（私有，单例模式）
     */
    Broker();
    
    /**
     * @brief 析构函数
     */
    ~Broker();
    
    /**
     * @brief 初始化死信队列
     */
    void initializeDeadLetterQueue();
    
    /**
     * @brief 后台清理线程函数
     */
    void backgroundCleanup();
    
    BrokerConfig m_config;                              ///< Broker配置
    std::unordered_map<std::string, TopicPtr> m_topics;  ///< 主题映射
    std::unordered_map<std::string, QueuePtr> m_queues;  ///< 队列映射
    std::shared_ptr<DeadLetterQueue> m_deadLetterQueue;  ///< 死信队列
    OffsetStorePtr m_offsetStore;                       ///< 偏移量存储
    
    mutable std::mutex m_topicsMutex;                   ///< 主题互斥锁
    mutable std::mutex m_queuesMutex;                   ///< 队列互斥锁
    
    std::atomic<bool> m_isInitialized{false};           ///< 是否已初始化
    std::atomic<bool> m_isRunning{false};               ///< 是否正在运行
    
    std::unique_ptr<std::thread> m_cleanupThread;       ///< 后台清理线程
    std::condition_variable m_cleanupCond;              ///< 清理线程条件变量
    std::mutex m_cleanupMutex;                          ///< 清理线程互斥锁
    
    std::atomic<uint64_t> m_totalEnqueueCount{0};      ///< 总入队计数
    std::atomic<uint64_t> m_totalDequeueCount{0};      ///< 总出队计数
};

} // namespace mq

#endif // BROKER_H
