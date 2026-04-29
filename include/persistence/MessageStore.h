/**
 * @file MessageStore.h
 * @brief 高性能消息队列系统 - 消息存储定义
 * 
 * 本文件定义了消息存储系统：
 * - MessageStore: 消息存储类
 * - Segment: 日志段结构
 * - IndexEntry: 索引条目结构
 * - MessageStoreConfig: 存储配置结构
 * 
 * 消息存储负责消息的持久化存储、索引管理和数据恢复。
 * 
 * @author High Performance MQ Team
 * @version 1.0
 * @date 2026-04-29
 */

#ifndef MESSAGE_STORE_H
#define MESSAGE_STORE_H

#include "Message.h"
#include "WAL.h"
#include <string>
#include <vector>
#include <unordered_map>
#include <mutex>
#include <memory>
#include <atomic>
#include <fstream>

namespace mq {
namespace persistence {

/**
 * @struct IndexEntry
 * @brief 索引条目结构
 * 
 * 用于快速定位消息在存储文件中的位置。
 */
struct IndexEntry {
    std::string messageId;           ///< 消息ID
    uint64_t offset;                  ///< 在文件中的偏移量
    uint32_t size;                    ///< 消息大小
    int64_t timestamp;                ///< 时间戳
    MessagePriority priority;         ///< 优先级
    
    /**
     * @brief 默认构造函数
     */
    IndexEntry()
        : offset(0)
        , size(0)
        , timestamp(0)
        , priority(MessagePriority::NORMAL)
    {}
};

/**
 * @struct Segment
 * @brief 日志段结构
 * 
 * 消息存储被分成多个段，每个段包含数据文件和索引文件。
 */
struct Segment {
    uint64_t baseOffset;              ///< 基础偏移量
    std::string dataFilePath;          ///< 数据文件路径
    std::string indexFilePath;         ///< 索引文件路径
    uint64_t currentOffset;            ///< 当前偏移量
    uint64_t messageCount;             ///< 消息数量
    bool isActive;                      ///< 是否为活动段
    
    /**
     * @brief 默认构造函数
     */
    Segment()
        : baseOffset(0)
        , currentOffset(0)
        , messageCount(0)
        , isActive(false)
    {}
};

/**
 * @struct MessageStoreConfig
 * @brief 消息存储配置结构
 */
struct MessageStoreConfig {
    std::string dataDir;                ///< 数据目录
    std::string topicName;               ///< 主题名称
    int64_t segmentSize;                 ///< 段大小（字节）
    int64_t maxMessageSize;              ///< 最大消息大小
    int64_t retentionTime;               ///< 保留时间（毫秒），-1表示永久
    int maxSegments;                      ///< 最大段数量
    bool enableIndex;                     ///< 是否启用索引
    bool enableCompaction;                ///< 是否启用压缩
    int flushIntervalMs;                  ///< 刷新间隔
    
    /**
     * @brief 默认构造函数
     */
    MessageStoreConfig()
        : dataDir("./data/topics")
        , segmentSize(512 * 1024 * 1024)  // 512MB
        , maxMessageSize(10 * 1024 * 1024)  // 10MB
        , retentionTime(-1)
        , maxSegments(100)
        , enableIndex(true)
        , enableCompaction(false)
        , flushIntervalMs(100)
    {}
};

/**
 * @class MessageStore
 * @brief 消息存储类
 * 
 * MessageStore负责消息的持久化存储，包括：
 * 1. 消息的写入和读取
 * 2. 索引管理
 * 3. 段管理
 * 4. 数据恢复
 * 
 * @note 消息存储是线程安全的。
 */
class MessageStore {
public:
    /**
     * @brief 构造函数
     * @param config 存储配置
     */
    explicit MessageStore(const MessageStoreConfig& config = MessageStoreConfig());
    
    /**
     * @brief 析构函数
     */
    ~MessageStore();
    
    /**
     * @brief 初始化消息存储
     * @return true 如果初始化成功；false 否则
     */
    bool initialize();
    
    /**
     * @brief 关闭消息存储
     */
    void shutdown();
    
    /**
     * @brief 存储消息
     * @param message 要存储的消息
     * @return true 如果存储成功；false 否则
     */
    bool store(ConstMessagePtr message);
    
    /**
     * @brief 批量存储消息
     * @param messages 消息列表
     * @return 成功存储的消息数量
     */
    size_t storeBatch(const std::vector<ConstMessagePtr>& messages);
    
    /**
     * @brief 根据消息ID读取消息
     * @param messageId 消息ID
     * @return 消息指针，如果不存在则返回nullptr
     */
    MessagePtr retrieve(const std::string& messageId);
    
    /**
     * @brief 从指定偏移量读取消息
     * @param offset 偏移量
     * @param maxCount 最大消息数量
     * @return 消息列表
     */
    std::vector<MessagePtr> retrieveFromOffset(uint64_t offset, size_t maxCount = 1);
    
    /**
     * @brief 从指定时间戳读取消息
     * @param timestamp 起始时间戳
     * @param maxCount 最大消息数量
     * @return 消息列表
     */
    std::vector<MessagePtr> retrieveFromTimestamp(int64_t timestamp, size_t maxCount = 100);
    
    /**
     * @brief 删除消息（逻辑删除）
     * @param messageId 消息ID
     * @return true 如果删除成功；false 否则
     */
    bool remove(const std::string& messageId);
    
    /**
     * @brief 检查消息是否存在
     * @param messageId 消息ID
     * @return true 如果存在；false 否则
     */
    bool contains(const std::string& messageId) const;
    
    /**
     * @brief 获取消息总数
     * @return 消息总数
     */
    uint64_t getMessageCount() const { return m_messageCount.load(); }
    
    /**
     * @brief 获取当前偏移量
     * @return 当前写入偏移量
     */
    uint64_t getCurrentOffset() const { return m_currentOffset.load(); }
    
    /**
     * @brief 强制刷新到磁盘
     */
    void flush();
    
    /**
     * @brief 创建检查点
     * @return true 如果创建成功；false 否则
     */
    bool createCheckpoint();
    
    /**
     * @brief 从检查点恢复
     * @return true 如果恢复成功；false 否则
     */
    bool recover();
    
    /**
     * @brief 清理过期数据
     */
    void cleanExpired();
    
    /**
     * @brief 检查是否已初始化
     * @return true 如果已初始化；false 否则
     */
    bool isInitialized() const { return m_isInitialized.load(); }
    
    /**
     * @brief 禁用拷贝构造函数
     */
    MessageStore(const MessageStore&) = delete;
    
    /**
     * @brief 禁用拷贝赋值运算符
     */
    MessageStore& operator=(const MessageStore&) = delete;

private:
    /**
     * @brief 打开活动段
     * @return true 如果打开成功；false 否则
     */
    bool openActiveSegment();
    
    /**
     * @brief 滚动到新段
     * @return true 如果滚动成功；false 否则
     */
    bool rollSegment();
    
    /**
     * @brief 加载现有段
     */
    void loadExistingSegments();
    
    /**
     * @brief 加载索引
     * @param segment 段
     * @return true 如果加载成功；false 否则
     */
    bool loadIndex(Segment& segment);
    
    /**
     * @brief 写入索引条目
     * @param entry 索引条目
     * @param segment 目标段
     * @return true 如果写入成功；false 否则
     */
    bool writeIndexEntry(const IndexEntry& entry, Segment& segment);
    
    /**
     * @brief 序列化消息
     * @param message 消息
     * @return 序列化的二进制数据
     */
    std::vector<uint8_t> serializeMessage(ConstMessagePtr message);
    
    /**
     * @brief 反序列化消息
     * @param data 二进制数据
     * @return 消息指针
     */
    MessagePtr deserializeMessage(const std::vector<uint8_t>& data);
    
    /**
     * @brief 生成段文件名
     * @param baseOffset 基础偏移量
     * @return 段文件名
     */
    std::string generateSegmentFileName(uint64_t baseOffset);
    
    /**
     * @brief 生成索引文件名
     * @param baseOffset 基础偏移量
     * @return 索引文件名
     */
    std::string generateIndexFileName(uint64_t baseOffset);
    
    MessageStoreConfig m_config;                    ///< 存储配置
    
    std::vector<Segment> m_segments;                ///< 所有段列表
    Segment* m_activeSegment;                        ///< 活动段指针
    
    std::unordered_map<std::string, IndexEntry> m_messageIndex;  ///< 消息ID到索引的映射
    
    std::atomic<uint64_t> m_messageCount{0};       ///< 消息总数
    std::atomic<uint64_t> m_currentOffset{0};      ///< 当前偏移量
    std::atomic<bool> m_isInitialized{false};       ///< 是否已初始化
    std::atomic<bool> m_isRunning{false};           ///< 是否正在运行
    
    mutable std::mutex m_segmentsMutex;             ///< 段操作互斥锁
    mutable std::mutex m_indexMutex;                ///< 索引操作互斥锁
    
    std::ofstream m_activeDataFile;                  ///< 活动数据文件
    std::ofstream m_activeIndexFile;                 ///< 活动索引文件
};

/**
 * @brief MessageStore指针类型定义
 */
using MessageStorePtr = std::shared_ptr<MessageStore>;

} // namespace persistence
} // namespace mq

#endif // MESSAGE_STORE_H
