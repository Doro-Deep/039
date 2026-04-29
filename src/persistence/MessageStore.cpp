/**
 * @file MessageStore.cpp
 * @brief 高性能消息队列系统 - 消息存储实现
 * 
 * 本文件实现了MessageStore类的核心方法。
 * 
 * @author High Performance MQ Team
 * @version 1.0
 * @date 2026-04-29
 */

#include "MessageStore.h"
#include <chrono>
#include <sstream>
#include <iomanip>
#include <filesystem>
#include <cstring>

namespace mq {
namespace persistence {

// ==================== MessageStore 实现 ====================

MessageStore::MessageStore(const MessageStoreConfig& config)
    : m_config(config)
    , m_activeSegment(nullptr) {
}

MessageStore::~MessageStore() {
    shutdown();
}

bool MessageStore::initialize() {
    if (m_isInitialized.load()) {
        return true;
    }
    
    // 创建主题目录
    std::string topicDir = m_config.dataDir + "/" + m_config.topicName;
    try {
        std::filesystem::create_directories(topicDir);
    } catch (...) {
        return false;
    }
    
    m_config.dataDir = topicDir;
    
    // 加载现有段
    loadExistingSegments();
    
    // 如果没有现有段，创建新段
    if (m_segments.empty()) {
        if (!rollSegment()) {
            return false;
        }
    } else {
        // 打开最后一个段作为活动段
        m_activeSegment = &m_segments.back();
        if (!openActiveSegment()) {
            return false;
        }
    }
    
    m_isInitialized.store(true);
    m_isRunning.store(true);
    
    return true;
}

void MessageStore::shutdown() {
    if (!m_isRunning.load()) {
        return;
    }
    
    m_isRunning.store(false);
    
    flush();
    
    if (m_activeDataFile.is_open()) {
        m_activeDataFile.close();
    }
    if (m_activeIndexFile.is_open()) {
        m_activeIndexFile.close();
    }
    
    m_isInitialized.store(false);
}

bool MessageStore::openActiveSegment() {
    if (!m_activeSegment) {
        return false;
    }
    
    // 打开数据文件（追加模式）
    m_activeDataFile.open(m_activeSegment->dataFilePath, 
                          std::ios::binary | std::ios::app);
    if (!m_activeDataFile.is_open()) {
        return false;
    }
    
    // 打开索引文件（追加模式）
    if (m_config.enableIndex) {
        m_activeIndexFile.open(m_activeSegment->indexFilePath,
                               std::ios::binary | std::ios::app);
        if (!m_activeIndexFile.is_open()) {
            m_activeDataFile.close();
            return false;
        }
    }
    
    return true;
}

bool MessageStore::rollSegment() {
    std::lock_guard<std::mutex> lock(m_segmentsMutex);
    
    // 关闭当前文件
    if (m_activeDataFile.is_open()) {
        m_activeDataFile.flush();
        m_activeDataFile.close();
    }
    if (m_activeIndexFile.is_open()) {
        m_activeIndexFile.flush();
        m_activeIndexFile.close();
    }
    
    // 创建新段
    Segment newSegment;
    newSegment.baseOffset = m_currentOffset.load();
    newSegment.currentOffset = newSegment.baseOffset;
    newSegment.messageCount = 0;
    newSegment.isActive = true;
    newSegment.dataFilePath = m_config.dataDir + "/" + generateSegmentFileName(newSegment.baseOffset);
    newSegment.indexFilePath = m_config.dataDir + "/" + generateIndexFileName(newSegment.baseOffset);
    
    // 更新旧的活动段
    if (m_activeSegment) {
        m_activeSegment->isActive = false;
    }
    
    // 添加新段
    m_segments.push_back(newSegment);
    m_activeSegment = &m_segments.back();
    
    // 打开新文件
    return openActiveSegment();
}

void MessageStore::loadExistingSegments() {
    // 简化实现：不加载现有段
}

bool MessageStore::loadIndex(Segment& segment) {
    // 简化实现
    return true;
}

bool MessageStore::writeIndexEntry(const IndexEntry& entry, Segment& segment) {
    if (!m_config.enableIndex || !m_activeIndexFile.is_open()) {
        return true;
    }
    
    // 写入索引条目
    // 简化实现：直接写入内存索引
    std::lock_guard<std::mutex> lock(m_indexMutex);
    m_messageIndex[entry.messageId] = entry;
    
    return true;
}

std::vector<uint8_t> MessageStore::serializeMessage(ConstMessagePtr message) {
    if (!message) {
        return {};
    }
    
    std::string serialized = message->serialize();
    return std::vector<uint8_t>(serialized.begin(), serialized.end());
}

MessagePtr MessageStore::deserializeMessage(const std::vector<uint8_t>& data) {
    if (data.empty()) {
        return nullptr;
    }
    
    std::string serialized(data.begin(), data.end());
    return std::make_shared<Message>(Message::deserialize(serialized));
}

std::string MessageStore::generateSegmentFileName(uint64_t baseOffset) {
    std::ostringstream oss;
    oss << "segment_" << std::setw(20) << std::setfill('0') << baseOffset << ".dat";
    return oss.str();
}

std::string MessageStore::generateIndexFileName(uint64_t baseOffset) {
    std::ostringstream oss;
    oss << "index_" << std::setw(20) << std::setfill('0') << baseOffset << ".idx";
    return oss.str();
}

bool MessageStore::store(ConstMessagePtr message) {
    if (!message || !m_isInitialized.load() || !m_isRunning.load()) {
        return false;
    }
    
    // 检查消息大小
    if (message->getBodySize() > static_cast<size_t>(m_config.maxMessageSize)) {
        return false;
    }
    
    std::lock_guard<std::mutex> lock(m_segmentsMutex);
    
    if (!m_activeSegment || !m_activeDataFile.is_open()) {
        return false;
    }
    
    // 序列化消息
    std::vector<uint8_t> serialized = serializeMessage(message);
    uint32_t msgSize = static_cast<uint32_t>(serialized.size());
    
    // 检查是否需要滚动段
    if (m_activeSegment->currentOffset + sizeof(msgSize) + msgSize > 
        m_activeSegment->baseOffset + static_cast<uint64_t>(m_config.segmentSize)) {
        if (!rollSegment()) {
            return false;
        }
    }
    
    // 写入消息大小
    m_activeDataFile.write(reinterpret_cast<const char*>(&msgSize), sizeof(msgSize));
    
    // 写入消息数据
    m_activeDataFile.write(reinterpret_cast<const char*>(serialized.data()), 
                           static_cast<std::streamsize>(msgSize));
    
    // 创建索引条目
    IndexEntry indexEntry;
    indexEntry.messageId = message->getMessageId();
    indexEntry.offset = m_activeSegment->currentOffset;
    indexEntry.size = msgSize;
    indexEntry.timestamp = message->getTimestamp();
    indexEntry.priority = message->getPriority();
    
    // 写入索引
    writeIndexEntry(indexEntry, *m_activeSegment);
    
    // 更新偏移量和计数
    m_activeSegment->currentOffset += sizeof(msgSize) + msgSize;
    m_activeSegment->messageCount++;
    m_currentOffset.store(m_activeSegment->currentOffset);
    m_messageCount++;
    
    return true;
}

size_t MessageStore::storeBatch(const std::vector<ConstMessagePtr>& messages) {
    size_t successCount = 0;
    
    for (const auto& message : messages) {
        if (store(message)) {
            successCount++;
        }
    }
    
    return successCount;
}

MessagePtr MessageStore::retrieve(const std::string& messageId) {
    std::lock_guard<std::mutex> lock(m_indexMutex);
    
    auto it = m_messageIndex.find(messageId);
    if (it == m_messageIndex.end()) {
        return nullptr;
    }
    
    // 简化实现：从索引获取，但实际需要从文件读取
    // 这里返回nullptr，因为我们没有完全实现文件读取
    return nullptr;
}

std::vector<MessagePtr> MessageStore::retrieveFromOffset(uint64_t offset, size_t maxCount) {
    // 简化实现
    return {};
}

std::vector<MessagePtr> MessageStore::retrieveFromTimestamp(int64_t timestamp, size_t maxCount) {
    // 简化实现
    return {};
}

bool MessageStore::remove(const std::string& messageId) {
    std::lock_guard<std::mutex> lock(m_indexMutex);
    
    auto it = m_messageIndex.find(messageId);
    if (it != m_messageIndex.end()) {
        m_messageIndex.erase(it);
        return true;
    }
    
    return false;
}

bool MessageStore::contains(const std::string& messageId) const {
    std::lock_guard<std::mutex> lock(m_indexMutex);
    return m_messageIndex.find(messageId) != m_messageIndex.end();
}

void MessageStore::flush() {
    if (m_activeDataFile.is_open()) {
        m_activeDataFile.flush();
    }
    if (m_activeIndexFile.is_open()) {
        m_activeIndexFile.flush();
    }
}

bool MessageStore::createCheckpoint() {
    flush();
    return true;
}

bool MessageStore::recover() {
    // 简化实现
    return true;
}

void MessageStore::cleanExpired() {
    if (m_config.retentionTime <= 0) {
        return;
    }
    
    int64_t now = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()
    ).count();
    
    // 简化实现：清理过期段
}

} // namespace persistence
} // namespace mq
