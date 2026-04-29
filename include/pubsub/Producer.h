/**
 * @file Producer.h
 * @brief 高性能消息队列系统 - 生产者定义
 * 
 * 本文件定义了消息生产者系统：
 * - Producer: 消息生产者类
 * - ProducerConfig: 生产者配置结构
 * - ProducerRecord: 生产者记录结构
 * 
 * 生产者负责将消息发布到消息队列系统。
 * 
 * @author High Performance MQ Team
 * @version 1.0
 * @date 2026-04-29
 */

#ifndef PRODUCER_H
#define PRODUCER_H

#include "Message.h"
#include "Broker.h"
#include <string>
#include <vector>
#include <mutex>
#include <memory>
#include <atomic>
#include <functional>
#include <unordered_map>
#include <chrono>

namespace mq {

/**
 * @enum DeliveryMode
 * @brief 消息投递模式
 */
enum class DeliveryMode : int {
    AT_MOST_ONCE = 0,    ///< 最多一次
    AT_LEAST_ONCE = 1,     ///< 至少一次
    EXACTLY_ONCE = 2        ///< 恰好一次（需要事务支持）
};

/**
 * @struct ProducerRecord
 * @brief 生产者记录结构
 * 
 * 表示要发送的消息记录，包含额外的发送元数据。
 */
struct ProducerRecord {
    std::string topic;                  ///< 目标主题
    std::string key;                    ///< 消息键（用于分区路由）
    std::string value;                  ///< 消息值
    MessagePriority priority;           ///< 消息优先级
    std::unordered_map<std::string, std::string> headers;  ///< 消息头
    int64_t timestamp;                  ///< 时间戳
    
    /**
     * @brief 默认构造函数
     */
    ProducerRecord()
        : priority(MessagePriority::NORMAL)
        , timestamp(0)
    {}
    
    /**
     * @brief 构造函数
     * @param t 主题
     * @param v 值
     */
    ProducerRecord(const std::string& t, const std::string& v)
        : topic(t)
        , value(v)
        , priority(MessagePriority::NORMAL)
        , timestamp(0)
    {}
    
    /**
     * @brief 构造函数
     * @param t 主题
     * @param k 键
     * @param v 值
     */
    ProducerRecord(const std::string& t, const std::string& k, const std::string& v)
        : topic(t)
        , key(k)
        , value(v)
        , priority(MessagePriority::NORMAL)
        , timestamp(0)
    {}
};

/**
 * @struct ProducerConfig
 * @brief 生产者配置结构
 */
struct ProducerConfig {
    std::string clientId;              ///< 客户端ID
    DeliveryMode deliveryMode;        ///< 投递模式
    int64_t requestTimeoutMs;           ///< 请求超时时间
    int64_t lingerMs;                   ///< 延迟发送时间（用于批量发送）
    size_t batchSize;                   ///< 批量大小
    int maxRetries;                     ///< 最大重试次数
    int64_t retryBackoffMs;            ///< 重试间隔
    bool enableIdempotence;             ///< 是否启用幂等性
    std::string transactionalId;       ///< 事务ID
    int acks;                           ///< 确认级别（0, 1, all）
    
    /**
     * @brief 默认构造函数
     */
    ProducerConfig()
        : deliveryMode(DeliveryMode::AT_LEAST_ONCE)
        , requestTimeoutMs(30000)
        , lingerMs(5)
        , batchSize(16 * 1024)  // 16KB
        , maxRetries(3)
        , retryBackoffMs(100)
        , enableIdempotence(false)
        , acks(1)
    {
        // 生成默认clientId
        clientId = "producer-" + std::to_string(
            std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::system_clock::now().time_since_epoch()
            ).count()
        );
    }
};

/**
 * @struct RecordMetadata
 * @brief 记录元数据结构
 * 
 * 消息发送后返回的元数据信息。
 */
struct RecordMetadata {
    std::string topic;                  ///< 主题
    int partition;                       ///< 分区
    int64_t offset;                      ///< 偏移量
    int64_t timestamp;                  ///< 时间戳
    std::string messageId;              ///< 消息ID
    bool hasOffset;                       ///< 是否有偏移量
    bool hasTimestamp;                   ///< 是否有时间戳
    
    /**
     * @brief 默认构造函数
     */
    RecordMetadata()
        : partition(-1)
        , offset(-1)
        , timestamp(-1)
        , hasOffset(false)
        , hasTimestamp(false)
    {}
};

/**
 * @class Callback
 * @brief 发送回调接口
 */
class Callback {
public:
    virtual ~Callback() = default;
    
    /**
     * @brief 发送完成回调
     * @param metadata 记录元数据
     * @param exception 异常信息（如果发送失败）
     */
    virtual void onCompletion(const RecordMetadata& metadata, 
                                const std::string& exception) = 0;
};

/**
 * @class Producer
 * @brief 消息生产者类
 * 
 * Producer负责将消息发布到消息队列系统。
 * 支持同步发送、异步发送和批量发送。
 * 
 * @note Producer是线程安全的，可以在多线程环境中使用。
 */
class Producer {
public:
    /**
     * @brief 构造函数
     * @param config 生产者配置
     */
    explicit Producer(const ProducerConfig& config = ProducerConfig());
    
    /**
     * @brief 析构函数
     */
    ~Producer();
    
    /**
     * @brief 初始化生产者
     * @return true 如果初始化成功；false 否则
     */
    bool initialize();
    
    /**
     * @brief 关闭生产者
     */
    void close();
    
    /**
     * @brief 同步发送消息
     * @param record 生产者记录
     * @return 记录元数据
     */
    RecordMetadata send(const ProducerRecord& record);
    
    /**
     * @brief 异步发送消息
     * @param record 生产者记录
     * @param callback 回调函数
     */
    void sendAsync(const ProducerRecord& record, 
                    std::function<void(const RecordMetadata&, const std::string&)> callback);
    
    /**
     * @brief 异步发送消息（带Callback对象）
     * @param record 生产者记录
     * @param callback 回调对象
     */
    void sendAsync(const ProducerRecord& record, std::shared_ptr<Callback> callback);
    
    /**
     * @brief 批量发送消息
     * @param records 生产者记录列表
     * @return 成功发送的数量
     */
    size_t sendBatch(const std::vector<ProducerRecord>& records);
    
    /**
     * @brief 发送消息到指定主题
     * @param topic 主题
     * @param message 消息
     * @return true 如果发送成功；false 否则
     */
    bool sendMessage(const std::string& topic, MessagePtr message);
    
    /**
     * @brief 发送字符串消息到指定主题
     * @param topic 主题
     * @param body 消息内容
     * @param priority 优先级
     * @return true 如果发送成功；false 否则
     */
    bool send(const std::string& topic, const std::string& body,
               MessagePriority priority = MessagePriority::NORMAL);
    
    /**
     * @brief 刷新缓冲区
     */
    void flush();
    
    /**
     * @brief 初始化事务
     */
    void initTransactions();
    
    /**
     * @brief 开始事务
     */
    void beginTransaction();
    
    /**
     * @brief 提交事务
     */
    void commitTransaction();
    
    /**
     * @brief 回滚事务
     */
    void abortTransaction();
    
    /**
     * @brief 检查是否在事务中
     * @return true 如果在事务中；false 否则
     */
    bool isInTransaction() const { return m_inTransaction.load(); }
    
    /**
     * @brief 获取生产者配置
     * @return 生产者配置的常量引用
     */
    const ProducerConfig& getConfig() const { return m_config; }
    
    /**
     * @brief 获取已发送消息数
     * @return 已发送消息总数
     */
    uint64_t getSentCount() const { return m_sentCount.load(); }
    
    /**
     * @brief 获取发送失败数
     * @return 发送失败总数
     */
    uint64_t getFailedCount() const { return m_failedCount.load(); }
    
    /**
     * @brief 检查是否已初始化
     * @return true 如果已初始化；false 否则
     */
    bool isInitialized() const { return m_isInitialized.load(); }
    
    /**
     * @brief 禁用拷贝构造函数
     */
    Producer(const Producer&) = delete;
    
    /**
     * @brief 禁用拷贝赋值运算符
     */
    Producer& operator=(const Producer&) = delete;

private:
    /**
     * @brief 将ProducerRecord转换为Message
     * @param record 生产者记录
     * @return 消息指针
     */
    MessagePtr recordToMessage(const ProducerRecord& record);
    
    /**
     * @brief 处理发送消息
     * @param message 消息
     * @param topic 主题
     * @return 记录元数据
     */
    RecordMetadata doSend(MessagePtr message, const std::string& topic);
    
    ProducerConfig m_config;                        ///< 生产者配置
    Broker* m_broker;                              ///< Broker指针
    
    std::atomic<bool> m_isInitialized{false};         ///< 是否已初始化
    std::atomic<bool> m_isClosed{false};        ///< 是否已关闭
    std::atomic<bool> m_inTransaction{false};    ///< 是否在事务中
    
    std::atomic<uint64_t> m_sentCount{0};       ///< 已发送计数
    std::atomic<uint64_t> m_failedCount{0};     ///< 失败计数
    
    mutable std::mutex m_mutex;                  ///< 互斥锁
    
    std::vector<std::pair<MessagePtr, std::function<void(const RecordMetadata&, const std::string&)>>> m_pendingBatch;  ///< 待发送的批量消息
};

/**
 * @brief 生产者指针类型定义
 */
using ProducerPtr = std::shared_ptr<Producer>;

} // namespace mq

#endif // PRODUCER_H
