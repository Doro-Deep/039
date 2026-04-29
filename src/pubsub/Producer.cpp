/**
 * @file Producer.cpp
 * @brief 高性能消息队列系统 - 生产者实现
 * 
 * 本文件实现了Producer类的核心方法。
 * 
 * @author High Performance MQ Team
 * @version 1.0
 * @date 2026-04-29
 */

#include "Producer.h"
#include <chrono>
#include <sstream>

namespace mq {

// ==================== Producer 实现 ====================

Producer::Producer(const ProducerConfig& config)
    : m_config(config)
    , m_broker(nullptr) {
}

Producer::~Producer() {
    close();
}

bool Producer::initialize() {
    if (m_isInitialized.load()) {
        return true;
    }
    
    // 获取Broker实例
    m_broker = &Broker::getInstance();
    
    // 确保Broker已初始化
    if (!m_broker->isInitialized()) {
        BrokerConfig brokerConfig;
        if (!m_broker->initialize(brokerConfig)) {
            return false;
        }
    }
    
    // 启动Broker（如果尚未启动）
    if (!m_broker->isRunning()) {
        m_broker->start();
    }
    
    m_isInitialized.store(true);
    
    return true;
}

void Producer::close() {
    if (m_isClosed.load()) {
        return;
    }
    
    // 刷新待发送的消息
    flush();
    
    m_isClosed.store(true);
    m_isInitialized.store(false);
}

MessagePtr Producer::recordToMessage(const ProducerRecord& record) {
    MessagePtr message = std::make_shared<Message>();
    
    message->setTopic(record.topic);
    message->setBody(record.value);
    message->setPriority(record.priority);
    
    // 设置自定义属性
    if (!record.key.empty()) {
        message->setProperty("key", record.key);
    }
    
    for (const auto& [key, value] : record.headers) {
        message->setProperty(key, value);
    }
    
    if (record.timestamp > 0) {
        // 注意：Message的timestamp是在构造时设置的，这里我们通过属性存储
        message->setProperty("producer.timestamp", std::to_string(record.timestamp));
    }
    
    return message;
}

RecordMetadata Producer::doSend(MessagePtr message, const std::string& topic) {
    RecordMetadata metadata;
    metadata.topic = topic;
    metadata.messageId = message->getMessageId();
    metadata.hasTimestamp = true;
    metadata.timestamp = message->getTimestamp();
    
    if (!m_broker) {
        m_failedCount++;
        return metadata;
    }
    
    bool success = m_broker->publish(topic, message);
    
    if (success) {
        m_sentCount++;
        metadata.hasOffset = true;
        metadata.offset = m_sentCount.load();  // 简化：使用发送计数作为偏移量
    } else {
        m_failedCount++;
    }
    
    return metadata;
}

RecordMetadata Producer::send(const ProducerRecord& record) {
    if (!m_isInitialized.load() || m_isClosed.load()) {
        RecordMetadata metadata;
        return metadata;
    }
    
    MessagePtr message = recordToMessage(record);
    return doSend(message, record.topic);
}

void Producer::sendAsync(const ProducerRecord& record,
                          std::function<void(const RecordMetadata&, const std::string&)> callback) {
    if (!m_isInitialized.load() || m_isClosed.load()) {
        if (callback) {
            RecordMetadata metadata;
            callback(metadata, "Producer not initialized or closed");
        }
        return;
    }
    
    // 简化实现：同步执行然后调用回调
    MessagePtr message = recordToMessage(record);
    RecordMetadata metadata = doSend(message, record.topic);
    
    if (callback) {
        std::string error;
        if (!metadata.hasOffset) {
            error = "Send failed";
        }
        callback(metadata, error);
    }
}

void Producer::sendAsync(const ProducerRecord& record, std::shared_ptr<Callback> callback) {
    sendAsync(record, [callback](const RecordMetadata& metadata, const std::string& error) {
        if (callback) {
            callback->onCompletion(metadata, error);
        }
    });
}

size_t Producer::sendBatch(const std::vector<ProducerRecord>& records) {
    if (!m_isInitialized.load() || m_isClosed.load()) {
        return 0;
    }
    
    size_t successCount = 0;
    
    for (const auto& record : records) {
        RecordMetadata metadata = send(record);
        if (metadata.hasOffset) {
            successCount++;
        }
    }
    
    return successCount;
}

bool Producer::sendMessage(const std::string& topic, MessagePtr message) {
    if (!m_isInitialized.load() || m_isClosed.load() || !message) {
        return false;
    }
    
    RecordMetadata metadata = doSend(message, topic);
    return metadata.hasOffset;
}

bool Producer::send(const std::string& topic, const std::string& body,
                     MessagePriority priority) {
    ProducerRecord record(topic, body);
    record.priority = priority;
    
    RecordMetadata metadata = send(record);
    return metadata.hasOffset;
}

void Producer::flush() {
    std::lock_guard<std::mutex> lock(m_mutex);
    
    // 处理待发送的批量消息
    for (auto& [message, callback] : m_pendingBatch) {
        RecordMetadata metadata;
        std::string error;
        
        if (message && m_broker) {
            bool success = m_broker->publish(message->getTopic(), message);
            if (success) {
                m_sentCount++;
                metadata.hasOffset = true;
                metadata.offset = m_sentCount.load();
            } else {
                m_failedCount++;
                error = "Send failed";
            }
        } else {
            error = "Invalid message or broker";
        }
        
        if (callback) {
            callback(metadata, error);
        }
    }
    
    m_pendingBatch.clear();
}

void Producer::initTransactions() {
    // 简化实现：事务支持的占位符
}

void Producer::beginTransaction() {
    if (!m_inTransaction.load()) {
        m_inTransaction.store(true);
    }
}

void Producer::commitTransaction() {
    if (m_inTransaction.load()) {
        flush();
        m_inTransaction.store(false);
    }
}

void Producer::abortTransaction() {
    if (m_inTransaction.load()) {
        std::lock_guard<std::mutex> lock(m_mutex);
        m_pendingBatch.clear();
        m_inTransaction.store(false);
    }
}

} // namespace mq
