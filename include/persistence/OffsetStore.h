/**
 * @file OffsetStore.h
 * @brief 高性能消息队列系统 - 偏移量存储定义
 * 
 * 本文件定义了偏移量存储系统：
 * - OffsetStore: 偏移量存储接口
 * - MemoryOffsetStore: 内存偏移量存储
 * - FileOffsetStore: 文件持久化偏移量存储
 * - OffsetEntry: 偏移量条目结构
 * 
 * 偏移量存储用于记录消费者组在各主题分区的消费进度，
 * 支持持久化和崩溃恢复。
 * 
 * @author High Performance MQ Team
 * @version 1.0
 * @date 2026-04-29
 */

#ifndef OFFSET_STORE_H
#define OFFSET_STORE_H

#include <string>
#include <unordered_map>
#include <vector>
#include <mutex>
#include <memory>
#include <atomic>
#include <fstream>
#include <chrono>

namespace mq {

/**
 * @struct OffsetEntry
 * @brief 偏移量条目结构
 * 
 * 记录特定消费者组在特定主题分区的消费偏移量。
 */
struct OffsetEntry {
    std::string groupId;                     ///< 消费者组ID
    std::string topic;                       ///< 主题名称
    int partition;                           ///< 分区号
    int64_t offset;                          ///< 偏移量值
    int64_t commitTimestamp;                  ///< 提交时间戳（毫秒）
    int64_t expireTimestamp;                  ///< 过期时间戳（-1表示永不过期）
    std::string metadata;                     ///< 元数据（JSON格式）
    
    /**
     * @brief 默认构造函数
     */
    OffsetEntry()
        : partition(-1)
        , offset(-1)
        , commitTimestamp(0)
        , expireTimestamp(-1)
    {}
    
    /**
     * @brief 检查是否已过期
     * @return true 如果已过期；false 否则
     */
    bool isExpired() const {
        if (expireTimestamp < 0) {
            return false;
        }
        int64_t now = std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch()
        ).count();
        return now >= expireTimestamp;
    }
    
    /**
     * @brief 生成唯一键
     * @return 唯一键字符串
     */
    std::string key() const {
        return groupId + "#" + topic + "#" + std::to_string(partition);
    }
    
    /**
     * @brief 序列化条目
     * @return 序列化的字符串
     */
    std::string serialize() const;
    
    /**
     * @brief 反序列化条目
     * @param data 序列化的字符串
     * @param entry 输出条目
     * @return true 如果反序列化成功；false 否则
     */
    static bool deserialize(const std::string& data, OffsetEntry& entry);
};

/**
 * @struct OffsetStoreConfig
 * @brief 偏移量存储配置
 */
struct OffsetStoreConfig {
    std::string storePath;                    ///< 存储路径
    bool enablePersistence;                    ///< 是否启用持久化
    int64_t flushIntervalMs;                  ///< 刷新间隔（毫秒）
    int64_t offsetRetentionMs;                ///< 偏移量保留时间（毫秒，-1表示永久）
    int maxBackupFiles;                       ///< 最大备份文件数
    int64_t maxFileSize;                      ///< 单个文件最大大小
    
    /**
     * @brief 默认构造函数
     */
    OffsetStoreConfig()
        : storePath("./data/offsets")
        , enablePersistence(true)
        , flushIntervalMs(5000)
        , offsetRetentionMs(-1)  // 永久保留
        , maxBackupFiles(10)
        , maxFileSize(64 * 1024 * 1024)  // 64MB
    {}
};

/**
 * @class OffsetStore
 * @brief 偏移量存储接口
 * 
 * 定义偏移量存储的核心接口，支持内存和文件两种实现。
 */
class OffsetStore {
public:
    /**
     * @brief 虚析构函数
     */
    virtual ~OffsetStore() = default;
    
    /**
     * @brief 初始化存储
     * @return true 如果初始化成功；false 否则
     */
    virtual bool initialize() = 0;
    
    /**
     * @brief 关闭存储
     */
    virtual void shutdown() = 0;
    
    /**
     * @brief 获取偏移量
     * @param groupId 消费者组ID
     * @param topic 主题名称
     * @param partition 分区号
     * @return 偏移量值，如果不存在则返回-1
     */
    virtual int64_t getOffset(const std::string& groupId, 
                                const std::string& topic, 
                                int partition) = 0;
    
    /**
     * @brief 获取偏移量条目
     * @param groupId 消费者组ID
     * @param topic 主题名称
     * @param partition 分区号
     * @return 偏移量条目，如果不存在则返回nullptr
     */
    virtual std::unique_ptr<OffsetEntry> getOffsetEntry(const std::string& groupId,
                                                           const std::string& topic,
                                                           int partition) = 0;
    
    /**
     * @brief 提交偏移量
     * @param groupId 消费者组ID
     * @param topic 主题名称
     * @param partition 分区号
     * @param offset 偏移量值
     * @param metadata 元数据（可选）
     * @return true 如果提交成功；false 否则
     */
    virtual bool commitOffset(const std::string& groupId,
                                const std::string& topic,
                                int partition,
                                int64_t offset,
                                const std::string& metadata = "") = 0;
    
    /**
     * @brief 批量提交偏移量
     * @param entries 偏移量条目列表
     * @return 成功提交的数量
     */
    virtual size_t commitBatch(const std::vector<OffsetEntry>& entries);
    
    /**
     * @brief 刷新到持久化存储
     * @return true 如果刷新成功；false 否则
     */
    virtual bool flush() = 0;
    
    /**
     * @brief 获取消费者组的所有偏移量
     * @param groupId 消费者组ID
     * @return 偏移量条目列表
     */
    virtual std::vector<OffsetEntry> getGroupOffsets(const std::string& groupId) = 0;
    
    /**
     * @brief 获取主题的所有偏移量
     * @param topic 主题名称
     * @return 偏移量条目列表
     */
    virtual std::vector<OffsetEntry> getTopicOffsets(const std::string& topic) = 0;
    
    /**
     * @brief 删除消费者组的偏移量
     * @param groupId 消费者组ID
     * @return true 如果删除成功；false 否则
     */
    virtual bool deleteGroupOffsets(const std::string& groupId) = 0;
    
    /**
     * @brief 清理过期偏移量
     * @return 清理的条目数量
     */
    virtual size_t cleanExpiredOffsets() = 0;
    
    /**
     * @brief 检查是否已初始化
     * @return true 如果已初始化；false 否则
     */
    bool isInitialized() const { return m_isInitialized.load(); }

protected:
    std::atomic<bool> m_isInitialized{false};  ///< 是否已初始化
};

/**
 * @class MemoryOffsetStore
 * @brief 内存偏移量存储
 * 
 * 纯内存实现的偏移量存储，不支持持久化。
 * 适合测试和临时使用。
 */
class MemoryOffsetStore : public OffsetStore {
public:
    /**
     * @brief 构造函数
     */
    MemoryOffsetStore();
    
    /**
     * @brief 析构函数
     */
    ~MemoryOffsetStore() override;
    
    /**
     * @brief 初始化存储
     * @return true 总是成功
     */
    bool initialize() override;
    
    /**
     * @brief 关闭存储
     */
    void shutdown() override;
    
    /**
     * @brief 获取偏移量
     */
    int64_t getOffset(const std::string& groupId, 
                       const std::string& topic, 
                       int partition) override;
    
    /**
     * @brief 获取偏移量条目
     */
    std::unique_ptr<OffsetEntry> getOffsetEntry(const std::string& groupId,
                                                   const std::string& topic,
                                                   int partition) override;
    
    /**
     * @brief 提交偏移量
     */
    bool commitOffset(const std::string& groupId,
                       const std::string& topic,
                       int partition,
                       int64_t offset,
                       const std::string& metadata = "") override;
    
    /**
     * @brief 刷新（内存实现不做任何事）
     * @return true 总是成功
     */
    bool flush() override;
    
    /**
     * @brief 获取消费者组的所有偏移量
     */
    std::vector<OffsetEntry> getGroupOffsets(const std::string& groupId) override;
    
    /**
     * @brief 获取主题的所有偏移量
     */
    std::vector<OffsetEntry> getTopicOffsets(const std::string& topic) override;
    
    /**
     * @brief 删除消费者组的偏移量
     */
    bool deleteGroupOffsets(const std::string& groupId) override;
    
    /**
     * @brief 清理过期偏移量
     */
    size_t cleanExpiredOffsets() override;

private:
    /**
     * @brief 生成唯一键
     */
    std::string makeKey(const std::string& groupId, 
                         const std::string& topic, 
                         int partition) const {
        return groupId + "#" + topic + "#" + std::to_string(partition);
    }
    
    std::unordered_map<std::string, OffsetEntry> m_offsets;  ///< 偏移量映射
    mutable std::mutex m_mutex;                                ///< 互斥锁
};

/**
 * @class FileOffsetStore
 * @brief 文件持久化偏移量存储
 * 
 * 基于文件的偏移量存储，支持持久化和崩溃恢复。
 * 使用追加写的日志文件记录偏移量变更，支持检查点。
 */
class FileOffsetStore : public OffsetStore {
public:
    /**
     * @brief 构造函数
     * @param config 存储配置
     */
    explicit FileOffsetStore(const OffsetStoreConfig& config = OffsetStoreConfig());
    
    /**
     * @brief 析构函数
     */
    ~FileOffsetStore() override;
    
    /**
     * @brief 初始化存储
     * @return true 如果初始化成功；false 否则
     */
    bool initialize() override;
    
    /**
     * @brief 关闭存储
     */
    void shutdown() override;
    
    /**
     * @brief 获取偏移量
     */
    int64_t getOffset(const std::string& groupId, 
                       const std::string& topic, 
                       int partition) override;
    
    /**
     * @brief 获取偏移量条目
     */
    std::unique_ptr<OffsetEntry> getOffsetEntry(const std::string& groupId,
                                                   const std::string& topic,
                                                   int partition) override;
    
    /**
     * @brief 提交偏移量
     */
    bool commitOffset(const std::string& groupId,
                       const std::string& topic,
                       int partition,
                       int64_t offset,
                       const std::string& metadata = "") override;
    
    /**
     * @brief 刷新到持久化存储
     * @return true 如果刷新成功；false 否则
     */
    bool flush() override;
    
    /**
     * @brief 获取消费者组的所有偏移量
     */
    std::vector<OffsetEntry> getGroupOffsets(const std::string& groupId) override;
    
    /**
     * @brief 获取主题的所有偏移量
     */
    std::vector<OffsetEntry> getTopicOffsets(const std::string& topic) override;
    
    /**
     * @brief 删除消费者组的偏移量
     */
    bool deleteGroupOffsets(const std::string& groupId) override;
    
    /**
     * @brief 清理过期偏移量
     */
    size_t cleanExpiredOffsets() override;
    
    /**
     * @brief 从文件恢复偏移量
     * @return 恢复的条目数量
     */
    size_t recoverFromFiles();
    
    /**
     * @brief 创建检查点
     * @return true 如果创建成功；false 否则
     */
    bool createCheckpoint();
    
    /**
     * @brief 获取配置
     * @return 配置的常量引用
     */
    const OffsetStoreConfig& getConfig() const { return m_config; }

private:
    /**
     * @brief 生成唯一键
     */
    std::string makeKey(const std::string& groupId, 
                         const std::string& topic, 
                         int partition) const {
        return groupId + "#" + topic + "#" + std::to_string(partition);
    }
    
    /**
     * @brief 打开新的日志文件
     * @return true 如果打开成功；false 否则
     */
    bool openNewLogFile();
    
    /**
     * @brief 关闭当前日志文件
     */
    void closeCurrentFile();
    
    /**
     * @brief 滚动日志文件
     * @return true 如果滚动成功；false 否则
     */
    bool rollLogFile();
    
    /**
     * @brief 追加条目到日志文件
     * @param entry 偏移量条目
     * @return true 如果追加成功；false 否则
     */
    bool appendToLogFile(const OffsetEntry& entry);
    
    /**
     * @brief 生成日志文件名
     * @param sequence 序列号
     * @return 文件名
     */
    std::string generateLogFileName(uint64_t sequence);
    
    /**
     * @brief 列出所有日志文件
     * @return 日志文件列表（按时间排序）
     */
    std::vector<std::string> listLogFiles();
    
    /**
     * @brief 从文件解析条目
     * @param filePath 文件路径
     * @param entries 输出条目列表
     * @return 解析的条目数量
     */
    size_t parseLogFile(const std::string& filePath, std::vector<OffsetEntry>& entries);
    
    /**
     * @brief 检查文件是否需要滚动
     * @return true 如果需要滚动；false 否则
     */
    bool needsRoll() const;
    
    OffsetStoreConfig m_config;                     ///< 存储配置
    std::unordered_map<std::string, OffsetEntry> m_offsets;  ///< 偏移量映射
    
    std::ofstream m_currentLogFile;                 ///< 当前日志文件
    std::string m_currentLogFilePath;              ///< 当前日志文件路径
    uint64_t m_currentFileSize;                     ///< 当前文件大小
    uint64_t m_currentSequence;                     ///< 当前序列号
    
    std::atomic<bool> m_isRunning{false};          ///< 是否正在运行
    
    mutable std::mutex m_offsetsMutex;              ///< 偏移量互斥锁
    mutable std::mutex m_fileMutex;                 ///< 文件操作互斥锁
};

/**
 * @brief 偏移量存储指针类型定义
 */
using OffsetStorePtr = std::shared_ptr<OffsetStore>;

} // namespace mq

#endif // OFFSET_STORE_H
