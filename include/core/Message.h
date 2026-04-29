/**
 * @file Message.h
 * @brief 高性能消息队列系统 - 消息数据结构定义
 * 
 * 本文件定义了消息队列系统的核心数据结构：
 * - Message: 消息的基本结构
 * - MessageStatus: 消息状态枚举
 * - MessagePriority: 消息优先级枚举
 * - MessageHeader: 消息头信息
 * - MessageBody: 消息体信息
 * 
 * @author High Performance MQ Team
 * @version 1.0
 * @date 2026-04-29
 */

#ifndef MESSAGE_H
#define MESSAGE_H

#include <string>
#include <cstdint>
#include <chrono>
#include <unordered_map>
#include <memory>

namespace mq {

/**
 * @enum MessagePriority
 * @brief 消息优先级枚举
 * 
 * 定义了消息的优先级级别，优先级越高的消息会被优先处理。
 * 范围从LOWEST(0)到HIGHEST(9)，共10个级别。
 */
enum class MessagePriority : int {
    LOWEST = 0,     ///< 最低优先级
    LOW = 2,        ///< 低优先级
    NORMAL = 5,     ///< 普通优先级（默认）
    HIGH = 7,       ///< 高优先级
    HIGHEST = 9     ///< 最高优先级
};

/**
 * @enum MessageStatus
 * @brief 消息状态枚举
 * 
 * 定义了消息在生命周期中的各种状态。
 */
enum class MessageStatus : int {
    PENDING = 0,        ///< 待处理：消息已发布，等待消费
    PROCESSING = 1,     ///< 处理中：消息正在被消费者处理
    CONSUMED = 2,       ///< 已消费：消息已被成功消费
    RETRYING = 3,       ///< 重试中：消息消费失败，正在重试
    DEAD_LETTER = 4,    ///< 死信：消息多次重试失败，进入死信队列
    EXPIRED = 5         ///< 已过期：消息超过TTL未被消费
};

/**
 * @struct MessageHeader
 * @brief 消息头结构
 * 
 * 包含消息的元数据信息，不包含实际的消息内容。
 * 这些信息用于消息的路由、过滤、持久化等操作。
 */
struct MessageHeader {
    std::string messageId;              ///< 消息唯一标识符（UUID格式）
    std::string topic;                  ///< 消息所属主题
    MessagePriority priority;           ///< 消息优先级
    int64_t timestamp;                  ///< 消息发布时间戳（毫秒级）
    int64_t expirationTime;             ///< 消息过期时间戳（毫秒级），0表示永不过期
    int retryCount;                     ///< 重试次数
    int maxRetryCount;                  ///< 最大重试次数
    MessageStatus status;               ///< 消息当前状态
    int partition;                      ///< 消息所属分区（发布时设置，默认-1表示未分配）
    std::string correlationId;          ///< 关联ID，用于请求-响应模式
    std::string replyTo;                ///< 回复主题，用于请求-响应模式
    std::string contentType;            ///< 消息内容类型（如：application/json）
    std::string contentEncoding;        ///< 消息内容编码（如：UTF-8）
    std::unordered_map<std::string, std::string> properties;  ///< 自定义属性，用于消息过滤
    
    /**
     * @brief 默认构造函数
     * 
     * 初始化消息头的默认值：
     * - priority: NORMAL
     * - timestamp: 当前时间
     * - expirationTime: 0（永不过期）
     * - retryCount: 0
     * - maxRetryCount: 3
     * - status: PENDING
     * - partition: -1（未分配）
     */
    MessageHeader() 
        : priority(MessagePriority::NORMAL)
        , timestamp(std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch()).count())
        , expirationTime(0)
        , retryCount(0)
        , maxRetryCount(3)
        , status(MessageStatus::PENDING)
        , partition(-1)
    {}
};

/**
 * @struct MessageBody
 * @brief 消息体结构
 * 
 * 包含消息的实际内容数据。
 */
struct MessageBody {
    std::string data;                   ///< 消息内容数据
    size_t size;                        ///< 消息内容大小（字节）
    
    /**
     * @brief 默认构造函数
     */
    MessageBody() : size(0) {}
    
    /**
     * @brief 带参数构造函数
     * @param d 消息内容字符串
     */
    explicit MessageBody(const std::string& d) 
        : data(d), size(d.size()) {}
};

/**
 * @class Message
 * @brief 消息类
 * 
 * 消息队列系统的核心数据结构，包含消息头和消息体。
 * 所有在系统中传递的消息都使用这个类的实例。
 * 
 * @note 消息是不可变的，一旦创建就不能修改其内容。
 */
class Message {
public:
    /**
     * @brief 默认构造函数
     * 
     * 创建一个空消息，自动生成唯一的messageId。
     */
    Message();
    
    /**
     * @brief 带参数构造函数
     * @param topic 消息所属主题
     * @param body 消息内容
     * @param priority 消息优先级（默认NORMAL）
     */
    Message(const std::string& topic, const std::string& body, 
            MessagePriority priority = MessagePriority::NORMAL);
    
    /**
     * @brief 完整构造函数
     * @param header 消息头
     * @param body 消息体
     */
    Message(const MessageHeader& header, const MessageBody& body);
    
    /**
     * @brief 析构函数
     */
    ~Message() = default;
    
    /**
     * @brief 拷贝构造函数
     * @param other 要拷贝的消息
     */
    Message(const Message& other) = default;
    
    /**
     * @brief 移动构造函数
     * @param other 要移动的消息
     */
    Message(Message&& other) noexcept = default;
    
    /**
     * @brief 拷贝赋值运算符
     * @param other 要拷贝的消息
     * @return 引用到当前对象
     */
    Message& operator=(const Message& other) = default;
    
    /**
     * @brief 移动赋值运算符
     * @param other 要移动的消息
     * @return 引用到当前对象
     */
    Message& operator=(Message&& other) noexcept = default;
    
    // ==================== Getter 方法 ====================
    
    /**
     * @brief 获取消息ID
     * @return 消息唯一标识符
     */
    const std::string& getMessageId() const { return m_header.messageId; }
    
    /**
     * @brief 获取消息主题
     * @return 消息所属主题
     */
    const std::string& getTopic() const { return m_header.topic; }
    
    /**
     * @brief 获取消息优先级
     * @return 消息优先级
     */
    MessagePriority getPriority() const { return m_header.priority; }
    
    /**
     * @brief 获取消息时间戳
     * @return 消息发布时间戳（毫秒级）
     */
    int64_t getTimestamp() const { return m_header.timestamp; }
    
    /**
     * @brief 获取消息过期时间
     * @return 消息过期时间戳（毫秒级）
     */
    int64_t getExpirationTime() const { return m_header.expirationTime; }
    
    /**
     * @brief 获取重试次数
     * @return 当前重试次数
     */
    int getRetryCount() const { return m_header.retryCount; }
    
    /**
     * @brief 获取最大重试次数
     * @return 最大重试次数
     */
    int getMaxRetryCount() const { return m_header.maxRetryCount; }
    
    /**
     * @brief 获取消息状态
     * @return 消息当前状态
     */
    MessageStatus getStatus() const { return m_header.status; }
    
    /**
     * @brief 获取消息所属分区
     * @return 分区号，-1表示未分配
     */
    int getPartition() const { return m_header.partition; }
    
    /**
     * @brief 获取关联ID
     * @return 关联ID
     */
    const std::string& getCorrelationId() const { return m_header.correlationId; }
    
    /**
     * @brief 获取回复主题
     * @return 回复主题
     */
    const std::string& getReplyTo() const { return m_header.replyTo; }
    
    /**
     * @brief 获取内容类型
     * @return 内容类型
     */
    const std::string& getContentType() const { return m_header.contentType; }
    
    /**
     * @brief 获取内容编码
     * @return 内容编码
     */
    const std::string& getContentEncoding() const { return m_header.contentEncoding; }
    
    /**
     * @brief 获取自定义属性
     * @param key 属性键
     * @return 属性值，如果不存在则返回空字符串
     */
    std::string getProperty(const std::string& key) const {
        auto it = m_header.properties.find(key);
        return it != m_header.properties.end() ? it->second : "";
    }
    
    /**
     * @brief 获取所有自定义属性
     * @return 自定义属性的常量引用
     */
    const std::unordered_map<std::string, std::string>& getProperties() const {
        return m_header.properties;
    }
    
    /**
     * @brief 获取消息内容
     * @return 消息内容字符串
     */
    const std::string& getBody() const { return m_body.data; }
    
    /**
     * @brief 获取消息内容大小
     * @return 消息内容大小（字节）
     */
    size_t getBodySize() const { return m_body.size; }
    
    /**
     * @brief 获取消息头
     * @return 消息头的常量引用
     */
    const MessageHeader& getHeader() const { return m_header; }
    
    /**
     * @brief 获取消息体
     * @return 消息体的常量引用
     */
    const MessageBody& getMessageBody() const { return m_body; }
    
    // ==================== Setter 方法 ====================
    
    /**
     * @brief 设置消息主题
     * @param topic 主题名称
     */
    void setTopic(const std::string& topic) { m_header.topic = topic; }
    
    /**
     * @brief 设置消息优先级
     * @param priority 消息优先级
     */
    void setPriority(MessagePriority priority) { m_header.priority = priority; }
    
    /**
     * @brief 设置消息过期时间
     * @param ttl 生存时间（毫秒），从当前时间开始计算
     */
    void setTTL(int64_t ttl) {
        if (ttl > 0) {
            m_header.expirationTime = m_header.timestamp + ttl;
        } else {
            m_header.expirationTime = 0;
        }
    }
    
    /**
     * @brief 设置最大重试次数
     * @param count 最大重试次数
     */
    void setMaxRetryCount(int count) { m_header.maxRetryCount = count; }
    
    /**
     * @brief 设置消息状态
     * @param status 消息状态
     */
    void setStatus(MessageStatus status) { m_header.status = status; }
    
    /**
     * @brief 设置关联ID
     * @param id 关联ID
     */
    void setCorrelationId(const std::string& id) { m_header.correlationId = id; }
    
    /**
     * @brief 设置回复主题
     * @param topic 回复主题
     */
    void setReplyTo(const std::string& topic) { m_header.replyTo = topic; }
    
    /**
     * @brief 设置内容类型
     * @param type 内容类型
     */
    void setContentType(const std::string& type) { m_header.contentType = type; }
    
    /**
     * @brief 设置内容编码
     * @param encoding 内容编码
     */
    void setContentEncoding(const std::string& encoding) { m_header.contentEncoding = encoding; }
    
    /**
     * @brief 设置自定义属性
     * @param key 属性键
     * @param value 属性值
     */
    void setProperty(const std::string& key, const std::string& value) {
        m_header.properties[key] = value;
    }
    
    /**
     * @brief 设置消息内容
     * @param body 消息内容字符串
     */
    void setBody(const std::string& body) {
        m_body.data = body;
        m_body.size = body.size();
    }
    
    // ==================== 业务方法 ====================
    
    /**
     * @brief 增加重试次数
     * 
     * 将重试次数加1，并检查是否超过最大重试次数。
     * @return true 如果还可以重试；false 如果已达到最大重试次数
     */
    bool incrementRetryCount() {
        m_header.retryCount++;
        return m_header.retryCount < m_header.maxRetryCount;
    }
    
    /**
     * @brief 检查消息是否已过期
     * @return true 如果消息已过期；false 否则
     */
    bool isExpired() const {
        if (m_header.expirationTime == 0) {
            return false;
        }
        int64_t now = std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch()).count();
        return now > m_header.expirationTime;
    }
    
    /**
     * @brief 检查消息是否可以重试
     * @return true 如果可以重试；false 否则
     */
    bool canRetry() const {
        return m_header.retryCount < m_header.maxRetryCount;
    }
    
    /**
     * @brief 序列化为字符串
     * @return 序列化后的字符串
     */
    std::string serialize() const;
    
    /**
     * @brief 从字符串反序列化
     * @param data 序列化的字符串
     * @return 反序列化的消息对象
     */
    static Message deserialize(const std::string& data);
    
    /**
     * @brief 生成唯一消息ID
     * @return UUID格式的消息ID
     */
    static std::string generateMessageId();
    
    /**
     * @brief 优先级比较运算符
     * 
     * 用于优先级队列的排序，高优先级消息排在前面。
     * @param other 要比较的消息
     * @return true 如果当前消息优先级低于other消息
     */
    bool operator<(const Message& other) const {
        return static_cast<int>(m_header.priority) < static_cast<int>(other.m_header.priority);
    }
    
    /**
     * @brief 优先级比较运算符
     * @param other 要比较的消息
     * @return true 如果当前消息优先级高于other消息
     */
    bool operator>(const Message& other) const {
        return static_cast<int>(m_header.priority) > static_cast<int>(other.m_header.priority);
    }

private:
    MessageHeader m_header;  ///< 消息头
    MessageBody m_body;      ///< 消息体
};

/**
 * @brief 消息指针类型定义
 * 
 * 使用shared_ptr来管理消息的生命周期，支持多线程安全的引用计数。
 */
using MessagePtr = std::shared_ptr<Message>;

/**
 * @brief 消息常量指针类型定义
 */
using ConstMessagePtr = std::shared_ptr<const Message>;

} // namespace mq

#endif // MESSAGE_H
