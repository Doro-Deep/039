/**
 * @file Topic.cpp
 * @brief 高性能消息队列系统 - 主题类实现
 * 
 * 本文件实现了Topic类的所有方法，包括：
 * - 消息发布
 * - 消息消费
 * - 分区管理
 * 
 * @author High Performance MQ Team
 * @version 1.0
 * @date 2026-04-29
 */

#include "Topic.h"
#include <algorithm>
#include <functional>

namespace mq {

// ==================== Topic 类实现 ====================

Topic::Topic(const std::string& name, const TopicConfig& config)
    : m_config(config) {
    m_config.name = name;
    initializePartitions();
}

void Topic::initializePartitions() {
    std::lock_guard<std::mutex> lock(m_mutex);
    m_partitions.clear();
    for (int i = 0; i < m_config.partitionCount; ++i) {
        m_partitions.emplace_back(std::make_unique<Partition>(i));
    }
}

int Topic::selectPartition(MessagePtr message) const {
    if (m_config.partitionCount == 1) {
        return 0;
    }
    
    // 使用消息的关联ID或消息ID进行哈希，确保相同键的消息进入同一个分区
    std::string key = !message->getCorrelationId().empty() 
        ? message->getCorrelationId() 
        : message->getMessageId();
    
    std::hash<std::string> hasher;
    size_t hashValue = hasher(key);
    return static_cast<int>(hashValue % m_config.partitionCount);
}

bool Topic::publish(MessagePtr message) {
    if (!message) {
        return false;
    }
    
    // 检查消息大小
    if (message->getBodySize() > m_config.maxMessageSize) {
        return false;
    }
    
    int partitionIndex = selectPartition(message);
    if (partitionIndex < 0 || partitionIndex >= static_cast<int>(m_partitions.size())) {
        return false;
    }
    
    auto& partition = m_partitions[partitionIndex];
    std::lock_guard<std::mutex> lock(partition->mutex);
    
    // 添加消息到分区
    partition->messages.push_back(message);
    partition->messageMap[message->getMessageId()] = message;
    
    m_messageCount++;
    
    return true;
}

MessagePtr Topic::consume(int partition) {
    if (m_partitions.empty()) {
        return nullptr;
    }
    
    int targetPartition = partition;
    
    // 如果指定了无效的分区或使用-1，使用轮询策略选择分区
    if (partition < 0 || partition >= static_cast<int>(m_partitions.size())) {
        targetPartition = m_nextPartition.load() % m_config.partitionCount;
        m_nextPartition++;
    }
    
    // 尝试从目标分区获取消息，如果没有则尝试其他分区
    for (int i = 0; i < static_cast<int>(m_partitions.size()); ++i) {
        int currentPartition = (targetPartition + i) % m_config.partitionCount;
        auto& part = m_partitions[currentPartition];
        
        std::lock_guard<std::mutex> lock(part->mutex);
        
        if (part->readOffset < part->messages.size()) {
            MessagePtr message = part->messages[part->readOffset];
            
            // 检查消息是否过期
            if (message->isExpired()) {
                message->setStatus(MessageStatus::EXPIRED);
                part->readOffset++;
                continue;
            }
            
            // 检查消息状态
            if (message->getStatus() == MessageStatus::PENDING ||
                message->getStatus() == MessageStatus::RETRYING) {
                message->setStatus(MessageStatus::PROCESSING);
                part->readOffset++;
                return message;
            }
        }
    }
    
    return nullptr;
}

bool Topic::acknowledge(const std::string& messageId, bool success) {
    // 在所有分区中查找消息
    for (auto& partition : m_partitions) {
        std::lock_guard<std::mutex> lock(partition->mutex);
        
        auto it = partition->messageMap.find(messageId);
        if (it != partition->messageMap.end()) {
            MessagePtr message = it->second;
            
            if (success) {
                message->setStatus(MessageStatus::CONSUMED);
                m_consumedCount++;
            } else {
                // 消费失败，检查是否可以重试
                if (message->canRetry()) {
                    message->incrementRetryCount();
                    message->setStatus(MessageStatus::RETRYING);
                    
                    // 将消息重新放回队列末尾（实际实现中可能需要更复杂的策略）
                    // 这里简单标记为重试状态，实际应用可能需要延迟队列
                } else {
                    // 无法重试，标记为死信
                    message->setStatus(MessageStatus::DEAD_LETTER);
                }
            }
            
            return true;
        }
    }
    
    return false;
}

size_t Topic::getPartitionMessageCount(int partition) const {
    if (partition < 0 || partition >= static_cast<int>(m_partitions.size())) {
        return 0;
    }
    
    const auto& part = m_partitions[partition];
    std::lock_guard<std::mutex> lock(part->mutex);
    return part->messages.size();
}

int64_t Topic::getPartitionStartOffset(int partition) const {
    return 0;
}

int64_t Topic::getPartitionEndOffset(int partition) const {
    if (partition < 0 || partition >= static_cast<int>(m_partitions.size())) {
        return 0;
    }
    
    const auto& part = m_partitions[partition];
    std::lock_guard<std::mutex> lock(part->mutex);
    return static_cast<int64_t>(part->messages.size());
}

int64_t Topic::getPartitionReadOffset(int partition) const {
    if (partition < 0 || partition >= static_cast<int>(m_partitions.size())) {
        return 0;
    }
    
    const auto& part = m_partitions[partition];
    std::lock_guard<std::mutex> lock(part->mutex);
    return static_cast<int64_t>(part->readOffset);
}

bool Topic::isEmpty() const {
    return m_messageCount.load() == m_consumedCount.load();
}

void Topic::clear() {
    for (auto& partition : m_partitions) {
        std::lock_guard<std::mutex> lock(partition->mutex);
        partition->messages.clear();
        partition->messageMap.clear();
        partition->readOffset = 0;
    }
    m_messageCount.store(0);
    m_consumedCount.store(0);
}

void Topic::updateConfig(const TopicConfig& config) {
    std::lock_guard<std::mutex> lock(m_mutex);
    
    // 不能修改分区数量（实际实现中可能需要更复杂的重平衡）
    TopicConfig newConfig = config;
    newConfig.partitionCount = m_config.partitionCount;
    newConfig.name = m_config.name;
    
    m_config = newConfig;
}

} // namespace mq
