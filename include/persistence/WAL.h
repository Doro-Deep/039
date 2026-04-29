/**
 * @file WAL.h
 * @brief 高性能消息队列系统 - 预写日志(WAL)定义
 * 
 * 本文件定义了预写日志(Write-Ahead Log)系统：
 * - WAL: 预写日志类
 * - WALEntry: 日志条目结构
 * - WALConfig: WAL配置结构
 * 
 * 预写日志是消息持久化的核心机制，确保消息在处理前先写入磁盘，
 * 从而保证系统崩溃时消息不丢失。
 * 
 * @author High Performance MQ Team
 * @version 1.0
 * @date 2026-04-29
 */

#ifndef WAL_H
#define WAL_H

#include "Message.h"
#include <string>
#include <fstream>
#include <mutex>
#include <memory>
#include <atomic>
#include <vector>
#include <unordered_map>

namespace mq {
namespace persistence {

/**
 * @enum WALEntryType
 * @brief WAL日志条目类型枚举
 */
enum class WALEntryType : uint8_t {
    MESSAGE_PUBLISH = 0,      ///< 消息发布
    MESSAGE_CONSUME = 1,      ///< 消息消费
    MESSAGE_ACK = 2,           ///< 消息确认
    MESSAGE_RETRY = 3,         ///< 消息重试
    MESSAGE_DEAD_LETTER = 4,   ///< 消息进入死信队列
    TOPIC_CREATE = 5,          ///< 创建主题
    TOPIC_DELETE = 6,          ///< 删除主题
    CHECKPOINT = 7,            ///< 检查点
    TXN_BEGIN = 8,             ///< 事务开始
    TXN_COMMIT = 9,            ///< 事务提交
    TXN_ABORT = 10             ///< 事务回滚
};

/**
 * @struct WALEntry
 * @brief WAL日志条目结构
 * 
 * 表示WAL文件中的单个日志条目。
 */
struct WALEntry {
    uint64_t sequence;                    ///< 序列号
    WALEntryType type;                     ///< 条目类型
    int64_t timestamp;                     ///< 时间戳
    std::string topicName;                 ///< 主题名称
    std::string messageId;                 ///< 消息ID
    std::string payload;                   ///< 序列化的消息数据
    uint32_t checksum;                     ///< 校验和
    
    /**
     * @brief 默认构造函数
     */
    WALEntry()
        : sequence(0)
        , type(WALEntryType::MESSAGE_PUBLISH)
        , timestamp(0)
        , checksum(0)
    {}
    
    /**
     * @brief 计算校验和
     * @return 校验和值
     */
    uint32_t computeChecksum() const;
    
    /**
     * @brief 验证校验和
     * @return true 如果校验和有效；false 否则
     */
    bool validateChecksum() const;
};

/**
 * @struct WALConfig
 * @brief WAL配置结构
 */
struct WALConfig {
    std::string logDir;                    ///< 日志目录
    int64_t maxFileSize;                    ///< 单个日志文件最大大小（字节）
    int64_t retentionPeriod;                ///< 日志保留时间（毫秒）
    bool syncOnWrite;                        ///< 每次写入后是否同步到磁盘
    int flushIntervalMs;                     ///< 刷新间隔（毫秒）
    int maxRetainedFiles;                    ///< 最大保留文件数
    
    /**
     * @brief 默认构造函数
     */
    WALConfig()
        : logDir("./data/wal")
        , maxFileSize(128 * 1024 * 1024)  // 128MB
        , retentionPeriod(24 * 60 * 60 * 1000LL)  // 24小时
        , syncOnWrite(false)
        , flushIntervalMs(100)
        , maxRetainedFiles(10)
    {}
};

/**
 * @class WAL
 * @brief 预写日志类
 * 
 * WAL(Write-Ahead Log)是消息持久化的核心机制：
 * 1. 所有消息操作在执行前先写入WAL
 * 2. 系统崩溃后可以通过重放WAL恢复状态
 * 3. 支持检查点机制减少恢复时间
 * 
 * @note WAL是线程安全的，支持多线程并发写入。
 */
class WAL {
public:
    /**
     * @brief 构造函数
     * @param config WAL配置
     */
    explicit WAL(const WALConfig& config = WALConfig());
    
    /**
     * @brief 析构函数
     */
    ~WAL();
    
    /**
     * @brief 初始化WAL
     * @return true 如果初始化成功；false 否则
     */
    bool initialize();
    
    /**
     * @brief 关闭WAL
     */
    void shutdown();
    
    /**
     * @brief 写入日志条目
     * @param entry 日志条目
     * @return true 如果写入成功；false 否则
     */
    bool append(const WALEntry& entry);
    
    /**
     * @brief 写入消息发布日志
     * @param topicName 主题名称
     * @param message 消息
     * @return true 如果写入成功；false 否则
     */
    bool logMessagePublish(const std::string& topicName, ConstMessagePtr message);
    
    /**
     * @brief 写入消息确认日志
     * @param topicName 主题名称
     * @param messageId 消息ID
     * @param success 是否成功
     * @return true 如果写入成功；false 否则
     */
    bool logMessageAck(const std::string& topicName, const std::string& messageId, bool success);
    
    /**
     * @brief 写入消息重试日志
     * @param topicName 主题名称
     * @param messageId 消息ID
     * @param retryCount 重试次数
     * @return true 如果写入成功；false 否则
     */
    bool logMessageRetry(const std::string& topicName, const std::string& messageId, int retryCount);
    
    /**
     * @brief 写入死信日志
     * @param topicName 主题名称
     * @param messageId 消息ID
     * @param reason 死信原因
     * @return true 如果写入成功；false 否则
     */
    bool logDeadLetter(const std::string& topicName, const std::string& messageId, 
                        const std::string& reason);
    
    /**
     * @brief 创建检查点
     * @return true 如果创建成功；false 否则
     */
    bool createCheckpoint();
    
    /**
     * @brief 从检查点恢复
     * @return true 如果恢复成功；false 否则
     */
    bool recoverFromCheckpoint();
    
    /**
     * @brief 重放WAL日志
     * @param fromSequence 起始序列号（-1表示从最早开始）
     * @param callback 每条日志的回调函数
     * @return 重放的日志条目数量
     */
    size_t replay(int64_t fromSequence, 
                  std::function<bool(const WALEntry&)> callback);
    
    /**
     * @brief 获取当前序列号
     * @return 当前序列号
     */
    uint64_t getCurrentSequence() const { return m_currentSequence.load(); }
    
    /**
     * @brief 获取最后刷新的序列号
     * @return 最后刷新的序列号
     */
    uint64_t getLastFlushedSequence() const { return m_lastFlushedSequence.load(); }
    
    /**
     * @brief 强制刷新到磁盘
     */
    void flush();
    
    /**
     * @brief 检查WAL是否已初始化
     * @return true 如果已初始化；false 否则
     */
    bool isInitialized() const { return m_isInitialized.load(); }
    
    /**
     * @brief 禁用拷贝构造函数
     */
    WAL(const WAL&) = delete;
    
    /**
     * @brief 禁用拷贝赋值运算符
     */
    WAL& operator=(const WAL&) = delete;

private:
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
     * @brief 滚动日志文件（当文件大小超过限制时）
     * @return true 如果滚动成功；false 否则
     */
    bool rollLogFile();
    
    /**
     * @brief 清理旧的日志文件
     */
    void cleanOldFiles();
    
    /**
     * @brief 生成日志文件名
     * @param sequence 起始序列号
     * @return 日志文件名
     */
    std::string generateLogFileName(uint64_t sequence);
    
    /**
     * @brief 解析日志文件名获取序列号
     * @param fileName 文件名
     * @return 序列号，解析失败返回-1
     */
    static int64_t parseSequenceFromFileName(const std::string& fileName);
    
    /**
     * @brief 序列化日志条目
     * @param entry 日志条目
     * @return 序列化的二进制数据
     */
    std::vector<uint8_t> serializeEntry(const WALEntry& entry);
    
    /**
     * @brief 反序列化日志条目
     * @param data 二进制数据
     * @param entry 输出的日志条目
     * @return true 如果反序列化成功；false 否则
     */
    bool deserializeEntry(const std::vector<uint8_t>& data, WALEntry& entry);
    
    WALConfig m_config;                              ///< WAL配置
    std::ofstream m_currentFile;                     ///< 当前日志文件
    std::string m_currentFilePath;                   ///< 当前日志文件路径
    uint64_t m_currentFileSize;                      ///< 当前文件大小
    
    std::atomic<uint64_t> m_currentSequence{0};     ///< 当前序列号
    std::atomic<uint64_t> m_lastFlushedSequence{0}; ///< 最后刷新的序列号
    std::atomic<bool> m_isInitialized{false};        ///< 是否已初始化
    std::atomic<bool> m_isRunning{false};            ///< 是否正在运行
    
    mutable std::mutex m_fileMutex;                   ///< 文件操作互斥锁
    mutable std::mutex m_flushMutex;                  ///< 刷新互斥锁
    
    std::vector<std::string> m_logFiles;             ///< 所有日志文件列表
};

/**
 * @brief WAL指针类型定义
 */
using WALPtr = std::shared_ptr<WAL>;

} // namespace persistence
} // namespace mq

#endif // WAL_H
