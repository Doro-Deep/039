/**
 * @file Queue.h
 * @brief 高性能消息队列系统 - 队列类定义
 * 
 * 本文件定义了消息队列系统的队列类：
 * - Queue: 基础队列类
 * - PriorityQueue: 优先级队列类
 * - DelayQueue: 延迟队列类
 * - DeadLetterQueue: 死信队列类
 * 
 * 队列是消息存储和传递的核心组件，支持多种队列类型。
 * 
 * @author High Performance MQ Team
 * @version 1.0
 * @date 2026-04-29
 */

#ifndef QUEUE_H
#define QUEUE_H

#include "Message.h"
#include <string>
#include <queue>
#include <deque>
#include <unordered_map>
#include <mutex>
#include <condition_variable>
#include <atomic>
#include <memory>
#include <chrono>
#include <functional>

namespace mq {

/**
 * @enum QueueType
 * @brief 队列类型枚举
 */
enum class QueueType : int {
    NORMAL = 0,         ///< 普通队列
    PRIORITY = 1,       ///< 优先级队列
    DELAY = 2,          ///< 延迟队列
    DEAD_LETTER = 3     ///< 死信队列
};

/**
 * @struct QueueConfig
 * @brief 队列配置结构
 */
struct QueueConfig {
    std::string name;                    ///< 队列名称
    QueueType type;                      ///< 队列类型
    int64_t maxSize;                     ///< 最大消息数量，-1表示无限制
    int64_t maxBytes;                    ///< 最大字节数，-1表示无限制
    int64_t retentionTime;               ///< 消息保留时间（毫秒），-1表示永久保留
    bool isDurable;                       ///< 是否持久化
    bool isExclusive;                     ///< 是否独占队列
    bool autoDelete;                      ///< 是否自动删除
    
    /**
     * @brief 默认构造函数
     */
    QueueConfig()
        : type(QueueType::NORMAL)
        , maxSize(-1)
        , maxBytes(-1)
        , retentionTime(-1)
        , isDurable(true)
        , isExclusive(false)
        , autoDelete(false)
    {}
};

/**
 * @class IQueue
 * @brief 队列接口类
 * 
 * 定义队列的基本操作接口，所有队列类型都实现此接口。
 */
class IQueue {
public:
    virtual ~IQueue() = default;
    
    /**
     * @brief 入队操作
     * @param message 要入队的消息
     * @return true 如果入队成功；false 否则
     */
    virtual bool enqueue(MessagePtr message) = 0;
    
    /**
     * @brief 出队操作（非阻塞）
     * @return 消息指针，如果队列为空则返回nullptr
     */
    virtual MessagePtr dequeue() = 0;
    
    /**
     * @brief 阻塞出队操作
     * @param timeout 超时时间（毫秒），0表示无限等待
     * @return 消息指针，如果超时则返回nullptr
     */
    virtual MessagePtr dequeueBlocking(int64_t timeout = 0) = 0;
    
    /**
     * @brief 查看队首消息（不移除）
     * @return 消息指针，如果队列为空则返回nullptr
     */
    virtual MessagePtr peek() const = 0;
    
    /**
     * @brief 获取队列大小
     * @return 队列中的消息数量
     */
    virtual size_t size() const = 0;
    
    /**
     * @brief 检查队列是否为空
     * @return true 如果队列为空；false 否则
     */
    virtual bool isEmpty() const = 0;
    
    /**
     * @brief 清空队列
     */
    virtual void clear() = 0;
    
    /**
     * @brief 获取队列名称
     * @return 队列名称
     */
    virtual const std::string& getName() const = 0;
    
    /**
     * @brief 获取队列类型
     * @return 队列类型
     */
    virtual QueueType getType() const = 0;
    
    /**
     * @brief 根据消息ID获取消息
     * @param messageId 消息ID
     * @return 消息指针，如果不存在则返回nullptr
     */
    virtual MessagePtr getMessageById(const std::string& messageId) = 0;
    
    /**
     * @brief 确认消息
     * @param messageId 消息ID
     * @param success 是否处理成功
     * @return true 如果确认成功；false 否则
     */
    virtual bool acknowledge(const std::string& messageId, bool success) = 0;
};

/**
 * @class Queue
 * @brief 基础队列类
 * 
 * 使用FIFO（先进先出）策略的普通队列。
 * 支持多线程安全的入队和出队操作。
 */
class Queue : public IQueue {
public:
    /**
     * @brief 构造函数
     * @param name 队列名称
     * @param config 队列配置（可选）
     */
    explicit Queue(const std::string& name, const QueueConfig& config = QueueConfig());
    
    /**
     * @brief 析构函数
     */
    ~Queue() override = default;
    
    // ==================== IQueue 接口实现 ====================
    
    bool enqueue(MessagePtr message) override;
    MessagePtr dequeue() override;
    MessagePtr dequeueBlocking(int64_t timeout = 0) override;
    MessagePtr peek() const override;
    size_t size() const override;
    bool isEmpty() const override;
    void clear() override;
    const std::string& getName() const override { return m_config.name; }
    QueueType getType() const override { return m_config.type; }
    MessagePtr getMessageById(const std::string& messageId) override;
    bool acknowledge(const std::string& messageId, bool success) override;
    
    // ==================== 额外方法 ====================
    
    /**
     * @brief 获取队列配置
     * @return 队列配置的常量引用
     */
    const QueueConfig& getConfig() const { return m_config; }
    
    /**
     * @brief 获取入队消息总数
     * @return 入队消息总数
     */
    uint64_t getEnqueueCount() const { return m_enqueueCount.load(); }
    
    /**
     * @brief 获取出队消息总数
     * @return 出队消息总数
     */
    uint64_t getDequeueCount() const { return m_dequeueCount.load(); }

protected:
    QueueConfig m_config;                              ///< 队列配置
    std::deque<MessagePtr> m_messages;                ///< 消息队列
    std::unordered_map<std::string, MessagePtr> m_messageMap;  ///< 消息ID映射
    mutable std::mutex m_mutex;                        ///< 互斥锁
    mutable std::condition_variable m_condVar;         ///< 条件变量
    std::atomic<uint64_t> m_enqueueCount{0};          ///< 入队计数
    std::atomic<uint64_t> m_dequeueCount{0};          ///< 出队计数
    std::atomic<bool> m_isClosed{false};               ///< 队列是否关闭
    
    /**
     * @brief 检查是否可以入队
     * @param message 要入队的消息
     * @return true 如果可以入队；false 否则
     */
    virtual bool canEnqueue(MessagePtr message) const;
    
    /**
     * @brief 清理过期消息
     */
    virtual void cleanExpiredMessages();
};

/**
 * @class PriorityQueue
 * @brief 优先级队列类
 * 
 * 支持消息优先级的队列，高优先级消息先出队。
 * 优先级由MessagePriority枚举定义。
 */
class PriorityQueue : public Queue {
public:
    /**
     * @brief 构造函数
     * @param name 队列名称
     * @param config 队列配置（可选）
     */
    explicit PriorityQueue(const std::string& name, const QueueConfig& config = QueueConfig());
    
    /**
     * @brief 析构函数
     */
    ~PriorityQueue() override = default;
    
    // ==================== 重写方法 ====================
    
    bool enqueue(MessagePtr message) override;
    MessagePtr dequeue() override;
    MessagePtr peek() const override;
    size_t size() const override;
    bool isEmpty() const override;
    void clear() override;

private:
    /**
     * @brief 消息比较器
     * 
     * 用于优先级队列的排序，高优先级消息排在前面。
     */
    struct MessageComparator {
        bool operator()(const MessagePtr& a, const MessagePtr& b) const {
            return *a < *b;  // 使用Message的operator<
        }
    };
    
    std::priority_queue<MessagePtr, std::vector<MessagePtr>, MessageComparator> m_priorityQueue;
};

/**
 * @class DelayQueue
 * @brief 延迟队列类
 * 
 * 消息在指定延迟时间后才能被消费的队列。
 * 适用于定时任务、延迟通知等场景。
 */
class DelayQueue : public Queue {
public:
    /**
     * @brief 构造函数
     * @param name 队列名称
     * @param config 队列配置（可选）
     */
    explicit DelayQueue(const std::string& name, const QueueConfig& config = QueueConfig());
    
    /**
     * @brief 析构函数
     */
    ~DelayQueue() override = default;
    
    // ==================== 重写方法 ====================
    
    bool enqueue(MessagePtr message) override;
    MessagePtr dequeue() override;
    MessagePtr dequeueBlocking(int64_t timeout = 0) override;
    MessagePtr peek() const override;
    size_t size() const override;
    bool isEmpty() const override;
    void clear() override;
    
    /**
     * @brief 设置消息延迟时间
     * @param message 消息
     * @param delayMs 延迟时间（毫秒）
     */
    static void setDelay(MessagePtr message, int64_t delayMs);
    
    /**
     * @brief 获取消息可用时间
     * @param message 消息
     * @return 消息可用时间戳（毫秒）
     */
    static int64_t getAvailableTime(MessagePtr message);

private:
    /**
     * @brief 延迟消息比较器
     * 
     * 按照可用时间排序，早可用的消息排在前面。
     */
    struct DelayedMessageComparator {
        bool operator()(const MessagePtr& a, const MessagePtr& b) const {
            return getAvailableTime(a) > getAvailableTime(b);
        }
    };
    
    std::priority_queue<MessagePtr, std::vector<MessagePtr>, DelayedMessageComparator> m_delayQueue;
    
    /**
     * @brief 获取最早可用的消息
     * @return 消息指针，如果没有可用消息则返回nullptr
     */
    MessagePtr getEarliestAvailable() const;
};

/**
 * @class DeadLetterQueue
 * @brief 死信队列类
 * 
 * 存储无法正常消费的消息的队列。
 * 消息进入死信队列的情况：
 * 1. 消息重试次数超过最大值
 * 2. 消息过期
 * 3. 消费者明确拒绝消费
 */
class DeadLetterQueue : public Queue {
public:
    /**
     * @brief 死信原因枚举
     */
    enum class DeadLetterReason {
        MAX_RETRY_EXCEEDED = 0,   ///< 超过最大重试次数
        MESSAGE_EXPIRED = 1,       ///< 消息过期
        CONSUMER_REJECTED = 2,     ///< 消费者拒绝
        PROCESSING_ERROR = 3       ///< 处理错误
    };
    
    /**
     * @brief 构造函数
     * @param name 队列名称
     */
    explicit DeadLetterQueue(const std::string& name);
    
    /**
     * @brief 析构函数
     */
    ~DeadLetterQueue() override = default;
    
    /**
     * @brief 将消息移入死信队列
     * @param message 死信消息
     * @param reason 死信原因
     * @param originalTopic 原始主题
     * @param errorMessage 错误信息（可选）
     * @return true 如果成功；false 否则
     */
    bool addDeadLetter(MessagePtr message, DeadLetterReason reason, 
                       const std::string& originalTopic, 
                       const std::string& errorMessage = "");
    
    /**
     * @brief 获取死信原因
     * @param messageId 消息ID
     * @return 死信原因
     */
    DeadLetterReason getDeadLetterReason(const std::string& messageId) const;
    
    /**
     * @brief 获取原始主题
     * @param messageId 消息ID
     * @return 原始主题名称
     */
    std::string getOriginalTopic(const std::string& messageId) const;

private:
    /**
     * @brief 死信信息结构
     */
    struct DeadLetterInfo {
        DeadLetterReason reason;
        std::string originalTopic;
        std::string errorMessage;
        int64_t deadLetterTime;
    };
    
    std::unordered_map<std::string, DeadLetterInfo> m_deadLetterInfo;
    mutable std::mutex m_dlqMutex;
};

/**
 * @brief 队列指针类型定义
 */
using QueuePtr = std::shared_ptr<IQueue>;

/**
 * @brief 队列常量指针类型定义
 */
using ConstQueuePtr = std::shared_ptr<const IQueue>;

} // namespace mq

#endif // QUEUE_H
