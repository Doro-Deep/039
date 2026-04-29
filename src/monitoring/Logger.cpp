/**
 * @file Logger.cpp
 * @brief 高性能消息队列系统 - 日志记录器实现
 * 
 * 本文件实现了Logger类及其相关类的核心方法。
 * 
 * @author High Performance MQ Team
 * @version 1.0
 * @date 2026-04-29
 */

#include "Logger.h"
#include <iostream>
#include <iomanip>
#include <sstream>
#include <chrono>
#include <ctime>
#include <filesystem>

#ifdef _WIN32
#include <windows.h>
#else
#include <pthread.h>
#endif

namespace mq {
namespace monitoring {

// ==================== ConsoleAppender 实现 ====================

ConsoleAppender::ConsoleAppender(bool useColor)
    : m_useColor(useColor) {
}

ConsoleAppender::~ConsoleAppender() {
    close();
}

const char* ConsoleAppender::getColorCode(LogLevel level) const {
#ifdef _WIN32
    // Windows控制台使用不同的颜色代码
    switch (level) {
        case LogLevel::TRACE: return "";
        case LogLevel::DEBUG: return "";
        case LogLevel::INFO: return "";
        case LogLevel::WARN: return "";
        case LogLevel::ERROR: return "";
        case LogLevel::FATAL: return "";
        default: return "";
    }
#else
    // ANSI颜色代码
    switch (level) {
        case LogLevel::TRACE: return "\033[90m";    // 灰色
        case LogLevel::DEBUG: return "\033[36m";    // 青色
        case LogLevel::INFO: return "\033[32m";     // 绿色
        case LogLevel::WARN: return "\033[33m";     // 黄色
        case LogLevel::ERROR: return "\033[31m";    // 红色
        case LogLevel::FATAL: return "\033[35m";    // 紫色
        default: return "";
    }
#endif
}

const char* ConsoleAppender::getResetCode() const {
#ifdef _WIN32
    return "";
#else
    return "\033[0m";
#endif
}

void ConsoleAppender::append(const LogEntry& entry) {
    std::lock_guard<std::mutex> lock(m_mutex);
    
    std::ostream& os = (entry.level >= LogLevel::ERROR) ? std::cerr : std::cout;
    
    if (m_useColor) {
        os << getColorCode(entry.level);
    }
    
    os << entry.timestamp << " [" << levelToString(entry.level) << "] ";
    
    if (!entry.threadId.empty()) {
        os << "[" << entry.threadId << "] ";
    }
    
    if (!entry.fileName.empty()) {
        os << "[" << entry.fileName;
        if (entry.lineNumber > 0) {
            os << ":" << entry.lineNumber;
        }
        os << "] ";
    }
    
    if (!entry.functionName.empty()) {
        os << "(" << entry.functionName << ") ";
    }
    
    os << "- " << entry.message;
    
    if (m_useColor) {
        os << getResetCode();
    }
    
    os << std::endl;
}

void ConsoleAppender::flush() {
    std::cout.flush();
    std::cerr.flush();
}

void ConsoleAppender::close() {
    flush();
}

// ==================== FileAppender 实现 ====================

FileAppender::FileAppender(const LoggerConfig& config)
    : m_config(config)
    , m_currentFileSize(0)
    , m_isOpen(false) {
}

FileAppender::~FileAppender() {
    close();
}

bool FileAppender::openFile() {
    if (m_isOpen) {
        return true;
    }
    
    // 创建日志目录
    try {
        std::filesystem::create_directories(m_config.logDir);
    } catch (...) {
        // 忽略目录创建错误
    }
    
    m_currentFilePath = m_config.logDir + "/" + m_config.logFileName;
    
    m_fileStream.open(m_currentFilePath, std::ios::app);
    if (!m_fileStream.is_open()) {
        return false;
    }
    
    m_isOpen = true;
    
    // 获取当前文件大小
    try {
        m_currentFileSize = std::filesystem::file_size(m_currentFilePath);
    } catch (...) {
        m_currentFileSize = 0;
    }
    
    return true;
}

void FileAppender::closeFile() {
    if (m_fileStream.is_open()) {
        m_fileStream.flush();
        m_fileStream.close();
    }
    m_isOpen = false;
}

int64_t FileAppender::getCurrentFileSize() const {
    return m_currentFileSize;
}

bool FileAppender::shouldRoll() const {
    return m_currentFileSize >= m_config.maxFileSize;
}

void FileAppender::rollOver() {
    if (!m_isOpen) {
        return;
    }
    
    closeFile();
    
    // 重命名现有文件
    for (int i = m_config.maxBackupFiles - 1; i > 0; --i) {
        std::string oldName = m_config.logDir + "/" + m_config.logFileName + "." + std::to_string(i);
        std::string newName = m_config.logDir + "/" + m_config.logFileName + "." + std::to_string(i + 1);
        
        try {
            if (std::filesystem::exists(oldName)) {
                std::filesystem::rename(oldName, newName);
            }
        } catch (...) {
            // 忽略重命名错误
        }
    }
    
    // 重命名当前文件
    std::string firstBackup = m_config.logDir + "/" + m_config.logFileName + ".1";
    try {
        if (std::filesystem::exists(m_currentFilePath)) {
            std::filesystem::rename(m_currentFilePath, firstBackup);
        }
    } catch (...) {
        // 忽略重命名错误
    }
    
    // 打开新文件
    openFile();
}

void FileAppender::append(const LogEntry& entry) {
    std::lock_guard<std::mutex> lock(m_mutex);
    
    if (!m_isOpen && !openFile()) {
        return;
    }
    
    // 检查是否需要滚动文件
    if (shouldRoll()) {
        rollOver();
    }
    
    std::ostringstream oss;
    oss << entry.timestamp << " [" << levelToString(entry.level) << "] ";
    
    if (!entry.threadId.empty()) {
        oss << "[" << entry.threadId << "] ";
    }
    
    if (!entry.fileName.empty()) {
        oss << "[" << entry.fileName;
        if (entry.lineNumber > 0) {
            oss << ":" << entry.lineNumber;
        }
        oss << "] ";
    }
    
    if (!entry.functionName.empty()) {
        oss << "(" << entry.functionName << ") ";
    }
    
    oss << "- " << entry.message << std::endl;
    
    std::string logLine = oss.str();
    m_fileStream << logLine;
    
    m_currentFileSize += static_cast<int64_t>(logLine.size());
}

void FileAppender::flush() {
    std::lock_guard<std::mutex> lock(m_mutex);
    if (m_fileStream.is_open()) {
        m_fileStream.flush();
    }
}

void FileAppender::close() {
    std::lock_guard<std::mutex> lock(m_mutex);
    closeFile();
}

// ==================== Logger 实现 ====================

Logger::Logger()
    : m_isInitialized(false)
    , m_isRunning(false) {
}

Logger::~Logger() {
    shutdown();
}

Logger& Logger::getInstance() {
    static Logger instance;
    return instance;
}

bool Logger::initialize(const LoggerConfig& config) {
    if (m_isInitialized.load()) {
        return true;
    }
    
    m_config = config;
    
    // 创建输出器
    if (m_config.enableConsoleOutput) {
        m_consoleAppender = std::make_unique<ConsoleAppender>(true);
    }
    
    if (m_config.enableFileOutput) {
        m_fileAppender = std::make_unique<FileAppender>(config);
    }
    
    // 如果启用异步日志，启动异步线程
    if (m_config.enableAsyncLogging) {
        m_isRunning.store(true);
        m_asyncThread = std::make_unique<std::thread>(&Logger::asyncLoggingThread, this);
    }
    
    m_isInitialized.store(true);
    
    return true;
}

void Logger::shutdown() {
    if (!m_isInitialized.load()) {
        return;
    }
    
    m_isRunning.store(false);
    
    // 通知异步线程
    m_queueCond.notify_all();
    
    // 等待异步线程结束
    if (m_asyncThread && m_asyncThread->joinable()) {
        m_asyncThread->join();
    }
    m_asyncThread.reset();
    
    // 刷新缓冲区
    flush();
    
    // 关闭输出器
    if (m_consoleAppender) {
        m_consoleAppender->close();
    }
    if (m_fileAppender) {
        m_fileAppender->close();
    }
    
    m_isInitialized.store(false);
}

void Logger::asyncLoggingThread() {
    while (m_isRunning.load()) {
        std::unique_lock<std::mutex> lock(m_queueMutex);
        
        // 等待队列中有数据或被通知停止
        m_queueCond.wait(lock, [this]() {
            return !m_logQueue.empty() || !m_isRunning.load();
        });
        
        // 处理队列中的所有日志
        while (!m_logQueue.empty()) {
            LogEntry entry = m_logQueue.front();
            m_logQueue.pop();
            
            lock.unlock();
            
            // 输出日志
            if (m_consoleAppender) {
                m_consoleAppender->append(entry);
            }
            if (m_fileAppender) {
                m_fileAppender->append(entry);
            }
            
            lock.lock();
        }
    }
}

void Logger::enqueueEntry(const LogEntry& entry) {
    if (!m_config.enableAsyncLogging) {
        return;
    }
    
    std::lock_guard<std::mutex> lock(m_queueMutex);
    
    // 检查队列是否满
    if (m_logQueue.size() >= static_cast<size_t>(m_config.asyncQueueSize)) {
        // 队列满，丢弃最老的日志
        m_logQueue.pop();
    }
    
    m_logQueue.push(entry);
    m_queueCond.notify_one();
}

void Logger::log(LogLevel level, const std::string& message,
                  const std::string& fileName,
                  int lineNumber,
                  const std::string& functionName) {
    if (!m_isInitialized.load() || level < m_config.minLevel) {
        return;
    }
    
    LogEntry entry;
    entry.level = level;
    entry.message = message;
    entry.timestamp = getCurrentTimestamp();
    entry.timestampMs = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()
    ).count();
    entry.threadId = getCurrentThreadId();
    entry.fileName = fileName;
    entry.lineNumber = lineNumber;
    entry.functionName = functionName;
    entry.loggerName = m_config.loggerName;
    
    if (m_config.enableAsyncLogging) {
        enqueueEntry(entry);
    } else {
        // 同步输出
        if (m_consoleAppender) {
            m_consoleAppender->append(entry);
        }
        if (m_fileAppender) {
            m_fileAppender->append(entry);
        }
    }
}

void Logger::trace(const std::string& message,
                    const std::string& fileName,
                    int lineNumber,
                    const std::string& functionName) {
    log(LogLevel::TRACE, message, fileName, lineNumber, functionName);
}

void Logger::debug(const std::string& message,
                    const std::string& fileName,
                    int lineNumber,
                    const std::string& functionName) {
    log(LogLevel::DEBUG, message, fileName, lineNumber, functionName);
}

void Logger::info(const std::string& message,
                   const std::string& fileName,
                   int lineNumber,
                   const std::string& functionName) {
    log(LogLevel::INFO, message, fileName, lineNumber, functionName);
}

void Logger::warn(const std::string& message,
                   const std::string& fileName,
                   int lineNumber,
                   const std::string& functionName) {
    log(LogLevel::WARN, message, fileName, lineNumber, functionName);
}

void Logger::error(const std::string& message,
                    const std::string& fileName,
                    int lineNumber,
                    const std::string& functionName) {
    log(LogLevel::ERROR, message, fileName, lineNumber, functionName);
}

void Logger::fatal(const std::string& message,
                    const std::string& fileName,
                    int lineNumber,
                    const std::string& functionName) {
    log(LogLevel::FATAL, message, fileName, lineNumber, functionName);
}

bool Logger::isEnabled(LogLevel level) const {
    return level >= m_config.minLevel;
}

void Logger::flush() {
    if (m_consoleAppender) {
        m_consoleAppender->flush();
    }
    if (m_fileAppender) {
        m_fileAppender->flush();
    }
}

std::string Logger::formatEntry(const LogEntry& entry) const {
    return formatWithPattern(entry);
}

std::string Logger::formatWithPattern(const LogEntry& entry) const {
    // 简化实现：使用固定格式
    std::ostringstream oss;
    oss << entry.timestamp << " [" << levelToString(entry.level) << "] ";
    
    if (!entry.threadId.empty()) {
        oss << "[" << entry.threadId << "] ";
    }
    
    oss << "- " << entry.message;
    
    return oss.str();
}

std::string Logger::levelToString(LogLevel level) {
    switch (level) {
        case LogLevel::TRACE: return "TRACE";
        case LogLevel::DEBUG: return "DEBUG";
        case LogLevel::INFO: return "INFO";
        case LogLevel::WARN: return "WARN";
        case LogLevel::ERROR: return "ERROR";
        case LogLevel::FATAL: return "FATAL";
        case LogLevel::OFF: return "OFF";
        default: return "UNKNOWN";
    }
}

LogLevel Logger::stringToLevel(const std::string& levelStr) {
    std::string upper = levelStr;
    for (char& c : upper) c = static_cast<char>(std::toupper(c));
    
    if (upper == "TRACE") return LogLevel::TRACE;
    if (upper == "DEBUG") return LogLevel::DEBUG;
    if (upper == "INFO") return LogLevel::INFO;
    if (upper == "WARN") return LogLevel::WARN;
    if (upper == "ERROR") return LogLevel::ERROR;
    if (upper == "FATAL") return LogLevel::FATAL;
    if (upper == "OFF") return LogLevel::OFF;
    
    return LogLevel::INFO;
}

std::string Logger::getCurrentTimestamp() {
    auto now = std::chrono::system_clock::now();
    auto nowTimeT = std::chrono::system_clock::to_time_t(now);
    auto nowMs = std::chrono::duration_cast<std::chrono::milliseconds>(
        now.time_since_epoch()
    ) % 1000;
    
    std::ostringstream oss;
    oss << std::put_time(std::localtime(&nowTimeT), "%Y-%m-%d %H:%M:%S");
    oss << "." << std::setfill('0') << std::setw(3) << nowMs.count();
    
    return oss.str();
}

std::string Logger::getCurrentThreadId() {
    std::ostringstream oss;
    
#ifdef _WIN32
    oss << GetCurrentThreadId();
#else
    oss << pthread_self();
#endif
    
    return oss.str();
}

} // namespace monitoring
} // namespace mq
