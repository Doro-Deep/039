/**
 * @file Topic.h
 * @brief 高性能消息队列系统 - 主题类定义
 * 
 * 本文件定义了消息队列系统的主题类：
 * - Topic: 主题类，用于消息的分类和路由
 * - TopicConfig: 主题配置结构
 * 
 * 主题是发布订阅模式的核心，生产者将消息发布到主题，
 * 消费者订阅主题以接收消息。
 * 
 * @author High Performance MQ Team
 * @version 1.0
 * @date 2026-04-29
 */

#ifndef TOPIC_H
#define TOPIC_H

#include "Message.h"
#include <string>
#include <vector>
#include <unordered_map>
#include <mutex>
#include <memory>
#include <atomic>

namespace mq {

/**
 * @enum TopicType
 * @brief 主题类型枚举
 */
enum class TopicType : int {
    NORMAL = 0,         ///< 普通主题
    FIFO = 1,           ///< 先进先出主题（保证顺序）
    DELAY = 2,          ///< 延迟主题
    TRANSACTION = 3     ///< 事务主题
};

/**
 * @struct TopicConfig
 * @brief 主题配置结构
 * 
 * 包含主题的各种配置参数。
 */
struct TopicConfig {
    std::string name;                    ///< 主题名称
    TopicType type;                      ///< 主题类型
    int partitionCount;                  ///< 分区数量
    int replicationFactor;               ///< 副本因子
    int64_t retentionTime;               ///< 消息保留时间（毫秒），-1表示永久保留
    int64_t maxMessageSize;              ///< 最大消息大小（字节）
    bool isPersistent;                    ///< 是否持久化
    bool isAutoCreate;                    ///< 是否自动创建
    int maxConsumers;                     ///< 最大消费者数量
    
    /**
     * @brief 默认构造函数
     */
    TopicConfig()
        : type(TopicType::NORMAL)
        , partitionCount(1)
        , replicationFactor(1)
        , retentionTime(-1)
        , maxMessageSize(10 * 1024 * 1024)  // 10MB
        , isPersistent(true)
        , isAutoCreate(true)
        , maxConsumers(100)
    {}
};

/**
 * @class Topic
 * @brief 主题类
 * 
 * 主题是消息队列系统中的核心概念，用于：
 * 1. 消息的分类和路由
 * 2. 发布订阅模式的实现
 * 3. 消息的分区和存储
 * 
 * 每个主题可以有多个分区，每个分区是一个有序的消息队列。
 */
class Topic {
public:
    /**
     * @brief 构造函数
     * @param name 主题名称
     * @param config 主题配置（可选）
     */
    explicit Topic(const std::string& name, const TopicConfig& config = TopicConfig());
    
    /**
     * @brief 析构函数
     */
    ~Topic() = default;
    
    /**
     * @brief 禁用拷贝构造函数
     */
    Topic(const Topic&) = delete;
    
    /**
     * @brief 禁用拷贝赋值运算符
     */
    Topic& operator=(const Topic&) = delete;
    
    /**
     * @brief 移动构造函数
     */
    Topic(Topic&&) noexcept = default;
    
    /**
     * @brief 移动赋值运算符
     */
    Topic& operator=(Topic&&) noexcept = default;
    
    // ==================== Getter 方法 ====================
    
    /**
     * @brief 获取主题名称
     * @return 主题名称
     */
    const std::string& getName() const { return m_config.name; }
    
    /**
     * @brief 获取主题配置
     * @return 主题配置的常量引用
     */
    const TopicConfig& getConfig() const { return m_config; }
    
    /**
     * @brief 获取主题类型
     * @return 主题类型
     */
    TopicType getType() const { return m_config.type; }
    
    /**
     * @brief 获取分区数量
     * @return 分区数量
     */
    int getPartitionCount() const { return m_config.partitionCount; }
    
    /**
     * @brief 获取消息总数
     * @return 主题中的消息总数
     */
    uint64_t getMessageCount() const { return m_messageCount.load(); }
    
    /**
     * @brief 获取已消费消息数
     * @return 已消费的消息数量
     */
    uint64_t getConsumedCount() const { return m_consumedCount.load(); }
    
    /**
     * @brief 检查主题是否持久化
     * @return true 如果是持久化主题；false 否则
     */
    bool isPersistent() const { return m_config.isPersistent; }
    
    // ==================== 业务方法 ====================
    
    /**
     * @brief 发布消息到主题
     * @param message 要发布的消息
     * @return true 如果发布成功；false 否则
     * 
     * 此方法是线程安全的。
     */
    bool publish(MessagePtr message);
    
    /**
     * @brief 从主题消费消息
     * @param partition 分区号（-1表示任意分区）
     * @return 消息指针，如果没有消息则返回nullptr
     * 
     * 此方法是线程安全的。
     */
    MessagePtr consume(int partition = -1);
    
    /**
     * @brief 确认消息消费完成
     * @param messageId 消息ID
     * @param success 是否消费成功
     * @return true 如果确认成功；false 否则
     */
    bool acknowledge(const std::string& messageId, bool success);
    
    /**
     * @brief 获取分区中的消息数量
     * @param partition 分区号
     * @return 该分区中的消息数量
     */
    size_t getPartitionMessageCount(int partition) const;
    
    /**
     * @brief 获取分区的起始偏移量
     * @param partition 分区号
     * @return 起始偏移量，总是为0
     */
    int64_t getPartitionStartOffset(int partition) const;
    
    /**
     * @brief 获取分区的末尾偏移量
     * @param partition 分区号
     * @return 末尾偏移量（下一个可用的位置）
     */
    int64_t getPartitionEndOffset(int partition) const;
    
    /**
     * @brief 获取分区的当前读偏移量
     * @param partition 分区号
     * @return 当前读偏移量
     */
    int64_t getPartitionReadOffset(int partition) const;
    
    /**
     * @brief 检查主题是否为空
     * @return true 如果主题中没有消息；false 否则
     */
    bool isEmpty() const;
    
    /**
     * @brief 清空主题中的所有消息
     */
    void clear();
    
    /**
     * @brief 更新主题配置
     * @param config 新的主题配置
     */
    void updateConfig(const TopicConfig& config);

private:
    /**
     * @struct Partition
     * @brief 分区结构
     * 
     * 每个分区是一个独立的消息队列，包含消息存储和消费状态。
     */
    struct Partition {
        int id;                                      ///< 分区ID
        std::vector<MessagePtr> messages;           ///< 消息列表
        std::unordered_map<std::string, MessagePtr> messageMap;  ///< 消息ID到消息的映射
        size_t readOffset;                           ///< 读偏移量
        mutable std::mutex mutex;                    ///< 分区互斥锁
        
        explicit Partition(int partitionId)
            : id(partitionId), readOffset(0) {}
    };
    
    TopicConfig m_config;                              ///< 主题配置
    std::vector<std::unique_ptr<Partition>> m_partitions;  ///< 分区列表
    std::atomic<uint64_t> m_messageCount{0};          ///< 消息总数
    std::atomic<uint64_t> m_consumedCount{0};         ///< 已消费消息数
    std::atomic<int> m_nextPartition{0};              ///< 下一个要使用的分区（轮询）
    mutable std::mutex m_mutex;                        ///< 主题互斥锁
    
    /**
     * @brief 选择分区
     * @param message 消息（用于计算哈希）
     * @return 选中的分区索引
     */
    int selectPartition(MessagePtr message) const;
    
    /**
     * @brief 初始化分区
     */
    void initializePartitions();
};

/**
 * @brief 主题指针类型定义
 */
using TopicPtr = std::shared_ptr<Topic>;

/**
 * @brief 主题常量指针类型定义
 */
using ConstTopicPtr = std::shared_ptr<const Topic>;

} // namespace mq

#endif // TOPIC_H
