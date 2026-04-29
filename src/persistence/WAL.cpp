/**
 * @file WAL.cpp
 * @brief 高性能消息队列系统 - 预写日志实现
 * 
 * 本文件实现了WAL类的核心方法。
 * 
 * @author High Performance MQ Team
 * @version 1.0
 * @date 2026-04-29
 */

#include "WAL.h"
#include <chrono>
#include <sstream>
#include <iomanip>
#include <filesystem>
#include <algorithm>

namespace mq {
namespace persistence {

// ==================== WALEntry 实现 ====================

uint32_t WALEntry::computeChecksum() const {
    // 简单的校验和计算
    uint32_t checksum = 0;
    for (char c : topicName) {
        checksum += static_cast<uint8_t>(c);
    }
    for (char c : messageId) {
        checksum += static_cast<uint8_t>(c);
    }
    for (char c : payload) {
        checksum += static_cast<uint8_t>(c);
    }
    checksum += static_cast<uint32_t>(sequence);
    checksum += static_cast<uint32_t>(timestamp);
    return checksum;
}

bool WALEntry::validateChecksum() const {
    return checksum == computeChecksum();
}

// ==================== WAL 实现 ====================

WAL::WAL(const WALConfig& config)
    : m_config(config)
    , m_currentFileSize(0)
    , m_activeSegment(nullptr) {
}

WAL::~WAL() {
    shutdown();
}

bool WAL::initialize() {
    if (m_isInitialized.load()) {
        return true;
    }
    
    // 创建日志目录
    try {
        std::filesystem::create_directories(m_config.logDir);
    } catch (...) {
        return false;
    }
    
    m_isInitialized.store(true);
    m_isRunning.store(true);
    
    return openNewLogFile();
}

void WAL::shutdown() {
    if (!m_isRunning.load()) {
        return;
    }
    
    m_isRunning.store(false);
    
    flush();
    closeCurrentFile();
    
    m_isInitialized.store(false);
}

bool WAL::openNewLogFile() {
    std::lock_guard<std::mutex> lock(m_fileMutex);
    
    if (m_currentFile.is_open()) {
        closeCurrentFile();
    }
    
    uint64_t sequence = m_currentSequence.load();
    m_currentFilePath = m_config.logDir + "/" + generateLogFileName(sequence);
    
    m_currentFile.open(m_currentFilePath, std::ios::binary | std::ios::app);
    if (!m_currentFile.is_open()) {
        return false;
    }
    
    m_currentFileSize = 0;
    m_logFiles.push_back(m_currentFilePath);
    
    return true;
}

void WAL::closeCurrentFile() {
    if (m_currentFile.is_open()) {
        m_currentFile.flush();
        m_currentFile.close();
    }
}

bool WAL::rollLogFile() {
    if (m_currentFileSize >= m_config.maxFileSize) {
        return openNewLogFile();
    }
    return true;
}

void WAL::cleanOldFiles() {
    // 简化实现：保留最近的几个文件
    if (m_logFiles.size() > static_cast<size_t>(m_config.maxRetainedFiles)) {
        size_t filesToRemove = m_logFiles.size() - m_config.maxRetainedFiles;
        for (size_t i = 0; i < filesToRemove; ++i) {
            try {
                std::filesystem::remove(m_logFiles[i]);
            } catch (...) {
                // 忽略删除错误
            }
        }
        m_logFiles.erase(m_logFiles.begin(), m_logFiles.begin() + filesToRemove);
    }
}

std::string WAL::generateLogFileName(uint64_t sequence) {
    std::ostringstream oss;
    oss << "wal_" << std::setw(20) << std::setfill('0') << sequence << ".log";
    return oss.str();
}

int64_t WAL::parseSequenceFromFileName(const std::string& fileName) {
    // 格式: wal_00000000000000000001.log
    size_t underscorePos = fileName.find('_');
    size_t dotPos = fileName.find('.');
    
    if (underscorePos == std::string::npos || dotPos == std::string::npos) {
        return -1;
    }
    
    std::string sequenceStr = fileName.substr(underscorePos + 1, dotPos - underscorePos - 1);
    try {
        return std::stoll(sequenceStr);
    } catch (...) {
        return -1;
    }
}

std::vector<uint8_t> WAL::serializeEntry(const WALEntry& entry) {
    std::vector<uint8_t> data;
    
    // 序列化序列号
    uint64_t sequence = entry.sequence;
    data.insert(data.end(), 
                reinterpret_cast<uint8_t*>(&sequence),
                reinterpret_cast<uint8_t*>(&sequence) + sizeof(sequence));
    
    // 序列化类型
    uint8_t type = static_cast<uint8_t>(entry.type);
    data.push_back(type);
    
    // 序列化时间戳
    int64_t timestamp = entry.timestamp;
    data.insert(data.end(),
                reinterpret_cast<uint8_t*>(&timestamp),
                reinterpret_cast<uint8_t*>(&timestamp) + sizeof(timestamp));
    
    // 序列化主题名称长度和内容
    uint32_t topicLen = static_cast<uint32_t>(entry.topicName.size());
    data.insert(data.end(),
                reinterpret_cast<uint8_t*>(&topicLen),
                reinterpret_cast<uint8_t*>(&topicLen) + sizeof(topicLen));
    data.insert(data.end(), entry.topicName.begin(), entry.topicName.end());
    
    // 序列化消息ID长度和内容
    uint32_t msgIdLen = static_cast<uint32_t>(entry.messageId.size());
    data.insert(data.end(),
                reinterpret_cast<uint8_t*>(&msgIdLen),
                reinterpret_cast<uint8_t*>(&msgIdLen) + sizeof(msgIdLen));
    data.insert(data.end(), entry.messageId.begin(), entry.messageId.end());
    
    // 序列化payload长度和内容
    uint32_t payloadLen = static_cast<uint32_t>(entry.payload.size());
    data.insert(data.end(),
                reinterpret_cast<uint8_t*>(&payloadLen),
                reinterpret_cast<uint8_t*>(&payloadLen) + sizeof(payloadLen));
    data.insert(data.end(), entry.payload.begin(), entry.payload.end());
    
    // 序列化校验和
    uint32_t checksum = entry.checksum;
    data.insert(data.end(),
                reinterpret_cast<uint8_t*>(&checksum),
                reinterpret_cast<uint8_t*>(&checksum) + sizeof(checksum));
    
    return data;
}

bool WAL::deserializeEntry(const std::vector<uint8_t>& data, WALEntry& entry) {
    // 简化实现
    return false;
}

bool WAL::append(const WALEntry& entry) {
    if (!m_isInitialized.load() || !m_isRunning.load()) {
        return false;
    }
    
    std::lock_guard<std::mutex> lock(m_fileMutex);
    
    WALEntry mutableEntry = entry;
    mutableEntry.sequence = m_currentSequence.fetch_add(1);
    mutableEntry.timestamp = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()
    ).count();
    mutableEntry.checksum = mutableEntry.computeChecksum();
    
    std::vector<uint8_t> serialized = serializeEntry(mutableEntry);
    
    if (!m_currentFile.is_open()) {
        return false;
    }
    
    m_currentFile.write(reinterpret_cast<const char*>(serialized.data()), 
                        static_cast<std::streamsize>(serialized.size()));
    
    if (m_config.syncOnWrite) {
        m_currentFile.flush();
        m_lastFlushedSequence.store(mutableEntry.sequence);
    }
    
    m_currentFileSize += serialized.size();
    
    // 检查是否需要滚动文件
    rollLogFile();
    
    return true;
}

bool WAL::logMessagePublish(const std::string& topicName, ConstMessagePtr message) {
    if (!message) {
        return false;
    }
    
    WALEntry entry;
    entry.type = WALEntryType::MESSAGE_PUBLISH;
    entry.topicName = topicName;
    entry.messageId = message->getMessageId();
    entry.payload = message->serialize();
    
    return append(entry);
}

bool WAL::logMessageAck(const std::string& topicName, const std::string& messageId, bool success) {
    WALEntry entry;
    entry.type = success ? WALEntryType::MESSAGE_ACK : WALEntryType::MESSAGE_DEAD_LETTER;
    entry.topicName = topicName;
    entry.messageId = messageId;
    entry.payload = success ? "ACK_SUCCESS" : "ACK_FAILED";
    
    return append(entry);
}

bool WAL::logMessageRetry(const std::string& topicName, const std::string& messageId, int retryCount) {
    WALEntry entry;
    entry.type = WALEntryType::MESSAGE_RETRY;
    entry.topicName = topicName;
    entry.messageId = messageId;
    entry.payload = "RETRY_COUNT=" + std::to_string(retryCount);
    
    return append(entry);
}

bool WAL::logDeadLetter(const std::string& topicName, const std::string& messageId, 
                         const std::string& reason) {
    WALEntry entry;
    entry.type = WALEntryType::MESSAGE_DEAD_LETTER;
    entry.topicName = topicName;
    entry.messageId = messageId;
    entry.payload = reason;
    
    return append(entry);
}

bool WAL::createCheckpoint() {
    WALEntry entry;
    entry.type = WALEntryType::CHECKPOINT;
    entry.payload = "CHECKPOINT_AT_SEQUENCE_" + std::to_string(m_currentSequence.load());
    
    bool result = append(entry);
    if (result) {
        flush();
    }
    
    return result;
}

bool WAL::recoverFromCheckpoint() {
    // 简化实现
    return true;
}

size_t WAL::replay(int64_t fromSequence, std::function<bool(const WALEntry&)> callback) {
    // 简化实现
    return 0;
}

void WAL::flush() {
    std::lock_guard<std::mutex> lock(m_flushMutex);
    
    if (m_currentFile.is_open()) {
        m_currentFile.flush();
    }
    
    m_lastFlushedSequence.store(m_currentSequence.load() - 1);
}

} // namespace persistence
} // namespace mq
