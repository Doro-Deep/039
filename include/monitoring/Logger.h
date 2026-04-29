/**
 * @file Logger.h
 * @brief 高性能消息队列系统 - 日志记录器定义
 * 
 * 本文件定义了日志系统：
 * - LogLevel: 日志级别枚举
 * - LogEntry: 日志条目结构
 * - Logger: 日志记录器类
 * - LoggerConfig: 日志配置结构
 * 
 * 日志系统用于记录系统运行状态、错误信息和调试信息。
 * 
 * @author High Performance MQ Team
 * @version 1.0
 * @date 2026-04-29
 */

#ifndef LOGGER_H
#define LOGGER_H

#include <string>
#include <fstream>
#include <sstream>
#include <mutex>
#include <memory>
#include <atomic>
#include <unordered_map>
#include <chrono>
#include <thread>
#include <condition_variable>
#include <queue>

namespace mq {
namespace monitoring {

/**
 * @enum LogLevel
 * @brief 日志级别枚举
 * 
 * 定义了日志的严重程度级别，级别越高越严重。
 */
enum class LogLevel : int {
    TRACE = 0,      ///< 最详细的调试信息
    DEBUG = 1,      ///< 调试信息
    INFO = 2,       ///< 一般信息
    WARN = 3,       ///< 警告信息
    ERROR = 4,      ///< 错误信息
    FATAL = 5,      ///< 致命错误
    OFF = 6         ///< 关闭日志
};

/**
 * @struct LogEntry
 * @brief 日志条目结构
 * 
 * 表示一条完整的日志记录。
 */
struct LogEntry {
    LogLevel level;                  ///< 日志级别
    std::string message;              ///< 日志消息
    std::string timestamp;            ///< 时间戳字符串
    int64_t timestampMs;              ///< 时间戳（毫秒）
    std::string threadId;             ///< 线程ID
    std::string fileName;             ///< 文件名
    int lineNumber;                   ///< 行号
    std::string functionName;         ///< 函数名
    std::string loggerName;           ///< 日志器名称
    
    /**
     * @brief 默认构造函数
     */
    LogEntry()
        : level(LogLevel::INFO)
        , timestampMs(0)
        , lineNumber(0)
    {}
};

/**
 * @struct LoggerConfig
 * @brief 日志配置结构
 */
struct LoggerConfig {
    std::string loggerName;           ///< 日志器名称
    LogLevel minLevel;                ///< 最小日志级别
    bool enableConsoleOutput;          ///< 是否启用控制台输出
    bool enableFileOutput;             ///< 是否启用文件输出
    std::string logDir;                ///< 日志目录
    std::string logFileName;           ///< 日志文件名
    int64_t maxFileSize;               ///< 单个日志文件最大大小（字节）
    int maxBackupFiles;                ///< 最大备份文件数
    bool enableAsyncLogging;           ///< 是否启用异步日志
    int asyncQueueSize;                ///< 异步队列大小
    std::string logPattern;            ///< 日志格式模式
    
    /**
     * @brief 默认构造函数
     */
    LoggerConfig()
        : loggerName("default")
        , minLevel(LogLevel::INFO)
        , enableConsoleOutput(true)
        , enableFileOutput(true)
        , logDir("./logs")
        , logFileName("mq.log")
        , maxFileSize(100 * 1024 * 1024)  // 100MB
        , maxBackupFiles(10)
        , enableAsyncLogging(true)
        , asyncQueueSize(10000)
        , logPattern("[%timestamp%] [%level%] [%thread%] [%file%:%line%] - %message%")
    {}
};

/**
 * @class ILogAppender
 * @brief 日志输出器接口
 */
class ILogAppender {
public:
    virtual ~ILogAppender() = default;
    
    /**
     * @brief 追加日志条目
     * @param entry 日志条目
     */
    virtual void append(const LogEntry& entry) = 0;
    
    /**
     * @brief 刷新缓冲区
     */
    virtual void flush() = 0;
    
    /**
     * @brief 关闭输出器
     */
    virtual void close() = 0;
};

/**
 * @class ConsoleAppender
 * @brief 控制台输出器
 * 
 * 将日志输出到控制台。
 */
class ConsoleAppender : public ILogAppender {
public:
    /**
     * @brief 构造函数
     * @param useColor 是否使用彩色输出
     */
    explicit ConsoleAppender(bool useColor = true);
    
    /**
     * @brief 析构函数
     */
    ~ConsoleAppender() override;
    
    /**
     * @brief 追加日志条目
     * @param entry 日志条目
     */
    void append(const LogEntry& entry) override;
    
    /**
     * @brief 刷新缓冲区
     */
    void flush() override;
    
    /**
     * @brief 关闭输出器
     */
    void close() override;
    
    /**
     * @brief 设置是否使用彩色输出
     * @param useColor 是否使用彩色
     */
    void setUseColor(bool useColor) { m_useColor = useColor; }

private:
    /**
     * @brief 获取日志级别的颜色代码
     * @param level 日志级别
     * @return ANSI颜色代码
     */
    const char* getColorCode(LogLevel level) const;
    
    /**
     * @brief 获取重置颜色代码
     * @return ANSI重置颜色代码
     */
    const char* getResetCode() const;
    
    bool m_useColor;        ///< 是否使用彩色输出
    std::mutex m_mutex;      ///< 互斥锁
};

/**
 * @class FileAppender
 * @brief 文件输出器
 * 
 * 将日志输出到文件，支持文件滚动。
 */
class FileAppender : public ILogAppender {
public:
    /**
     * @brief 构造函数
     * @param config 日志配置
     */
    explicit FileAppender(const LoggerConfig& config);
    
    /**
     * @brief 析构函数
     */
    ~FileAppender() override;
    
    /**
     * @brief 追加日志条目
     * @param entry 日志条目
     */
    void append(const LogEntry& entry) override;
    
    /**
     * @brief 刷新缓冲区
     */
    void flush() override;
    
    /**
     * @brief 关闭输出器
     */
    void close() override;
    
    /**
     * @brief 检查日志文件是否需要滚动
     * @return true 如果需要滚动；false 否则
     */
    bool shouldRoll() const;
    
    /**
     * @brief 滚动日志文件
     */
    void rollOver();

private:
    /**
     * @brief 打开日志文件
     * @return true 如果打开成功；false 否则
     */
    bool openFile();
    
    /**
     * @brief 关闭日志文件
     */
    void closeFile();
    
    /**
     * @brief 获取当前文件大小
     * @return 文件大小（字节）
     */
    int64_t getCurrentFileSize() const;
    
    LoggerConfig m_config;              ///< 日志配置
    std::ofstream m_fileStream;         ///< 文件流
    std::string m_currentFilePath;      ///< 当前文件路径
    int64_t m_currentFileSize;          ///< 当前文件大小
    std::mutex m_mutex;                  ///< 互斥锁
    bool m_isOpen;                       ///< 文件是否已打开
};

/**
 * @class Logger
 * @brief 日志记录器类
 * 
 * Logger是系统的核心日志组件，提供统一的日志记录接口。
 * 支持同步和异步日志记录，支持多种输出目标。
 * 
 * @note Logger是单例模式。
 */
class Logger {
public:
    /**
     * @brief 获取单例实例
     * @return Logger引用
     */
    static Logger& getInstance();
    
    /**
     * @brief 初始化日志器
     * @param config 日志配置
     * @return true 如果初始化成功；false 否则
     */
    bool initialize(const LoggerConfig& config = LoggerConfig());
    
    /**
     * @brief 关闭日志器
     */
    void shutdown();
    
    /**
     * @brief 记录日志
     * @param level 日志级别
     * @param message 日志消息
     * @param fileName 文件名
     * @param lineNumber 行号
     * @param functionName 函数名
     */
    void log(LogLevel level, const std::string& message,
              const std::string& fileName = "",
              int lineNumber = 0,
              const std::string& functionName = "");
    
    /**
     * @brief 记录TRACE级别日志
     * @param message 日志消息
     * @param fileName 文件名
     * @param lineNumber 行号
     * @param functionName 函数名
     */
    void trace(const std::string& message,
                const std::string& fileName = "",
                int lineNumber = 0,
                const std::string& functionName = "");
    
    /**
     * @brief 记录DEBUG级别日志
     * @param message 日志消息
     * @param fileName 文件名
     * @param lineNumber 行号
     * @param functionName 函数名
     */
    void debug(const std::string& message,
                const std::string& fileName = "",
                int lineNumber = 0,
                const std::string& functionName = "");
    
    /**
     * @brief 记录INFO级别日志
     * @param message 日志消息
     * @param fileName 文件名
     * @param lineNumber 行号
     * @param functionName 函数名
     */
    void info(const std::string& message,
               const std::string& fileName = "",
               int lineNumber = 0,
               const std::string& functionName = "");
    
    /**
     * @brief 记录WARN级别日志
     * @param message 日志消息
     * @param fileName 文件名
     * @param lineNumber 行号
     * @param functionName 函数名
     */
    void warn(const std::string& message,
               const std::string& fileName = "",
               int lineNumber = 0,
               const std::string& functionName = "");
    
    /**
     * @brief 记录ERROR级别日志
     * @param message 日志消息
     * @param fileName 文件名
     * @param lineNumber 行号
     * @param functionName 函数名
     */
    void error(const std::string& message,
                const std::string& fileName = "",
                int lineNumber = 0,
                const std::string& functionName = "");
    
    /**
     * @brief 记录FATAL级别日志
     * @param message 日志消息
     * @param fileName 文件名
     * @param lineNumber 行号
     * @param functionName 函数名
     */
    void fatal(const std::string& message,
                const std::string& fileName = "",
                int lineNumber = 0,
                const std::string& functionName = "");
    
    /**
     * @brief 检查是否启用指定级别
     * @param level 日志级别
     * @return true 如果启用；false 否则
     */
    bool isEnabled(LogLevel level) const;
    
    /**
     * @brief 设置最小日志级别
     * @param level 最小日志级别
     */
    void setLevel(LogLevel level) { m_config.minLevel = level; }
    
    /**
     * @brief 获取最小日志级别
     * @return 最小日志级别
     */
    LogLevel getLevel() const { return m_config.minLevel; }
    
    /**
     * @brief 强制刷新
     */
    void flush();
    
    /**
     * @brief 格式化日志条目为字符串
     * @param entry 日志条目
     * @return 格式化后的字符串
     */
    std::string formatEntry(const LogEntry& entry) const;
    
    /**
     * @brief 将日志级别转换为字符串
     * @param level 日志级别
     * @return 级别名称字符串
     */
    static std::string levelToString(LogLevel level);
    
    /**
     * @brief 从字符串解析日志级别
     * @param levelStr 级别名称字符串
     * @return 日志级别
     */
    static LogLevel stringToLevel(const std::string& levelStr);
    
    /**
     * @brief 获取当前时间戳字符串
     * @return 格式化的时间戳字符串
     */
    static std::string getCurrentTimestamp();
    
    /**
     * @brief 获取当前线程ID字符串
     * @return 线程ID字符串
     */
    static std::string getCurrentThreadId();
    
    /**
     * @brief 禁用拷贝构造函数
     */
    Logger(const Logger&) = delete;
    
    /**
     * @brief 禁用拷贝赋值运算符
     */
    Logger& operator=(const Logger&) = delete;

private:
    /**
     * @brief 构造函数（私有，单例模式）
     */
    Logger();
    
    /**
     * @brief 析构函数
     */
    ~Logger();
    
    /**
     * @brief 异步日志线程函数
     */
    void asyncLoggingThread();
    
    /**
     * @brief 将日志条目加入异步队列
     * @param entry 日志条目
     */
    void enqueueEntry(const LogEntry& entry);
    
    /**
     * @brief 格式化日志模式
     * @param entry 日志条目
     * @return 格式化后的字符串
     */
    std::string formatWithPattern(const LogEntry& entry) const;
    
    LoggerConfig m_config;                        ///< 日志配置
    
    std::unique_ptr<ConsoleAppender> m_consoleAppender;  ///< 控制台输出器
    std::unique_ptr<FileAppender> m_fileAppender;        ///< 文件输出器
    
    std::atomic<bool> m_isInitialized{false};       ///< 是否已初始化
    std::atomic<bool> m_isRunning{false};           ///< 是否正在运行
    
    // 异步日志相关
    std::queue<LogEntry> m_logQueue;               ///< 日志队列
    std::mutex m_queueMutex;                        ///< 队列互斥锁
    std::condition_variable m_queueCond;            ///< 队列条件变量
    std::unique_ptr<std::thread> m_asyncThread;     ///< 异步线程
};

// ==================== 便捷宏定义 ====================

// 获取文件名（只保留文件名，不包含路径）
#define __FILENAME__ (strrchr(__FILE__, '\\') ? strrchr(__FILE__, '\\') + 1 : __FILE__)

// 日志宏
#define LOG_TRACE(msg) \
    mq::monitoring::Logger::getInstance().trace(msg, __FILENAME__, __LINE__, __FUNCTION__)

#define LOG_DEBUG(msg) \
    mq::monitoring::Logger::getInstance().debug(msg, __FILENAME__, __LINE__, __FUNCTION__)

#define LOG_INFO(msg) \
    mq::monitoring::Logger::getInstance().info(msg, __FILENAME__, __LINE__, __FUNCTION__)

#define LOG_WARN(msg) \
    mq::monitoring::Logger::getInstance().warn(msg, __FILENAME__, __LINE__, __FUNCTION__)

#define LOG_ERROR(msg) \
    mq::monitoring::Logger::getInstance().error(msg, __FILENAME__, __LINE__, __FUNCTION__)

#define LOG_FATAL(msg) \
    mq::monitoring::Logger::getInstance().fatal(msg, __FILENAME__, __LINE__, __FUNCTION__)

// 带格式的日志宏（使用printf风格）
#define LOG_TRACE_FMT(fmt, ...) \
    do { \
        char buf[4096]; \
        snprintf(buf, sizeof(buf), fmt, ##__VA_ARGS__); \
        mq::monitoring::Logger::getInstance().trace(buf, __FILENAME__, __LINE__, __FUNCTION__); \
    } while(0)

#define LOG_DEBUG_FMT(fmt, ...) \
    do { \
        char buf[4096]; \
        snprintf(buf, sizeof(buf), fmt, ##__VA_ARGS__); \
        mq::monitoring::Logger::getInstance().debug(buf, __FILENAME__, __LINE__, __FUNCTION__); \
    } while(0)

#define LOG_INFO_FMT(fmt, ...) \
    do { \
        char buf[4096]; \
        snprintf(buf, sizeof(buf), fmt, ##__VA_ARGS__); \
        mq::monitoring::Logger::getInstance().info(buf, __FILENAME__, __LINE__, __FUNCTION__); \
    } while(0)

#define LOG_WARN_FMT(fmt, ...) \
    do { \
        char buf[4096]; \
        snprintf(buf, sizeof(buf), fmt, ##__VA_ARGS__); \
        mq::monitoring::Logger::getInstance().warn(buf, __FILENAME__, __LINE__, __FUNCTION__); \
    } while(0)

#define LOG_ERROR_FMT(fmt, ...) \
    do { \
        char buf[4096]; \
        snprintf(buf, sizeof(buf), fmt, ##__VA_ARGS__); \
        mq::monitoring::Logger::getInstance().error(buf, __FILENAME__, __LINE__, __FUNCTION__); \
    } while(0)

#define LOG_FATAL_FMT(fmt, ...) \
    do { \
        char buf[4096]; \
        snprintf(buf, sizeof(buf), fmt, ##__VA_ARGS__); \
        mq::monitoring::Logger::getInstance().fatal(buf, __FILENAME__, __LINE__, __FUNCTION__); \
    } while(0)

} // namespace monitoring
} // namespace mq

#endif // LOGGER_H
