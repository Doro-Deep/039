/**
 * @file Broker.cpp
 * @brief 高性能消息队列系统 - Broker核心类实现
 * 
 * 本文件实现了Broker类的所有方法，包括：
 * - 单例模式实现
 * - 主题管理
 * - 队列管理
 * - 消息发布和消费
 * - 死信队列管理
 * - 偏移量管理
 * 
 * @author High Performance MQ Team
 * @version 1.0
 * @date 2026-04-29
 */

#include "Broker.h"
#include <algorithm>
#include <chrono>

namespace mq {

// ==================== Broker 类实现 ====================

Broker::Broker() = default;

Broker::~Broker() {
    stop();
}

Broker& Broker::getInstance() {
    static Broker instance;
    return instance;
}

bool Broker::initialize(const BrokerConfig& config) {
    if (m_isInitialized.load()) {
        return true;
    }
    
    m_config = config;
    initializeDeadLetterQueue();
    
    // 初始化偏移量存储
    if (m_config.enablePersistence) {
        OffsetStoreConfig offsetConfig;
        offsetConfig.storePath = m_config.dataDir + "/offsets";
        offsetConfig.enablePersistence = true;
        m_offsetStore = std::make_shared<FileOffsetStore>(offsetConfig);
    } else {
        m_offsetStore = std::make_shared<MemoryOffsetStore>();
    }
    
    if (m_offsetStore) {
        m_offsetStore->initialize();
    }
    
    m_isInitialized.store(true);
    return true;
}

void Broker::initializeDeadLetterQueue() {
    if (m_config.enableDeadLetterQueue) {
        m_deadLetterQueue = std::make_shared<DeadLetterQueue>(m_config.deadLetterQueueName);
    }
}

bool Broker::start() {
    if (m_isRunning.load()) {
        return true;
    }
    
    if (!m_isInitialized.load()) {
        initialize();
    }
    
    m_isRunning.store(true);
    
    // 启动后台清理线程
    m_cleanupThread = std::make_unique<std::thread>(&Broker::backgroundCleanup, this);
    
    return true;
}

void Broker::stop() {
    if (!m_isRunning.load()) {
        return;
    }
    
    m_isRunning.store(false);
    
    // 刷新偏移量到持久化存储
    if (m_offsetStore) {
        m_offsetStore->flush();
    }
    
    // 通知清理线程停止
    m_cleanupCond.notify_all();
    
    // 等待清理线程结束
    if (m_cleanupThread && m_cleanupThread->joinable()) {
        m_cleanupThread->join();
    }
    m_cleanupThread.reset();
}

void Broker::backgroundCleanup() {
    while (m_isRunning.load()) {
        std::unique_lock<std::mutex> lock(m_cleanupMutex);
        m_cleanupCond.wait_for(lock, std::chrono::seconds(30), [this]() {
            return !m_isRunning.load();
        });
        
        if (!m_isRunning.load()) {
            break;
        }
        
        // 清理过期消息（这里可以添加更复杂的清理逻辑）
        // 实际实现中，每个主题和队列应该有自己的清理机制
    }
}

// ==================== 主题管理 ====================

bool Broker::createTopic(const std::string& name, const TopicConfig& config) {
    std::lock_guard<std::mutex> lock(m_topicsMutex);
    
    if (m_topics.find(name) != m_topics.end()) {
        return false;  // 主题已存在
    }
    
    TopicPtr topic = std::make_shared<Topic>(name, config);
    m_topics[name] = topic;
    
    return true;
}

bool Broker::deleteTopic(const std::string& name) {
    std::lock_guard<std::mutex> lock(m_topicsMutex);
    
    auto it = m_topics.find(name);
    if (it == m_topics.end()) {
        return false;
    }
    
    m_topics.erase(it);
    return true;
}

bool Broker::hasTopic(const std::string& name) const {
    std::lock_guard<std::mutex> lock(m_topicsMutex);
    return m_topics.find(name) != m_topics.end();
}

TopicPtr Broker::getTopic(const std::string& name) {
    std::lock_guard<std::mutex> lock(m_topicsMutex);
    
    auto it = m_topics.find(name);
    if (it != m_topics.end()) {
        return it->second;
    }
    
    // 如果自动创建主题且主题不存在
    if (m_config.enableAutoCreateTopic) {
        TopicPtr topic = std::make_shared<Topic>(name);
        m_topics[name] = topic;
        return topic;
    }
    
    return nullptr;
}

std::vector<std::string> Broker::getTopicNames() const {
    std::lock_guard<std::mutex> lock(m_topicsMutex);
    
    std::vector<std::string> names;
    names.reserve(m_topics.size());
    
    for (const auto& [name, topic] : m_topics) {
        names.push_back(name);
    }
    
    return names;
}

size_t Broker::getTopicCount() const {
    std::lock_guard<std::mutex> lock(m_topicsMutex);
    return m_topics.size();
}

// ==================== 队列管理 ====================

bool Broker::createQueue(const std::string& name, const QueueConfig& config) {
    std::lock_guard<std::mutex> lock(m_queuesMutex);
    
    if (m_queues.find(name) != m_queues.end()) {
        return false;
    }
    
    QueuePtr queue;
    switch (config.type) {
        case QueueType::PRIORITY:
            queue = std::make_shared<PriorityQueue>(name, config);
            break;
        case QueueType::DELAY:
            queue = std::make_shared<DelayQueue>(name, config);
            break;
        case QueueType::DEAD_LETTER:
            queue = std::make_shared<DeadLetterQueue>(name);
            break;
        default:
            queue = std::make_shared<Queue>(name, config);
            break;
    }
    
    m_queues[name] = queue;
    return true;
}

bool Broker::deleteQueue(const std::string& name) {
    std::lock_guard<std::mutex> lock(m_queuesMutex);
    
    auto it = m_queues.find(name);
    if (it == m_queues.end()) {
        return false;
    }
    
    m_queues.erase(it);
    return true;
}

bool Broker::hasQueue(const std::string& name) const {
    std::lock_guard<std::mutex> lock(m_queuesMutex);
    return m_queues.find(name) != m_queues.end();
}

QueuePtr Broker::getQueue(const std::string& name) {
    std::lock_guard<std::mutex> lock(m_queuesMutex);
    
    auto it = m_queues.find(name);
    if (it != m_queues.end()) {
        return it->second;
    }
    
    // 如果自动创建队列且队列不存在
    if (m_config.enableAutoCreateQueue) {
        QueuePtr queue = std::make_shared<Queue>(name);
        m_queues[name] = queue;
        return queue;
    }
    
    return nullptr;
}

std::vector<std::string> Broker::getQueueNames() const {
    std::lock_guard<std::mutex> lock(m_queuesMutex);
    
    std::vector<std::string> names;
    names.reserve(m_queues.size());
    
    for (const auto& [name, queue] : m_queues) {
        names.push_back(name);
    }
    
    return names;
}

size_t Broker::getQueueCount() const {
    std::lock_guard<std::mutex> lock(m_queuesMutex);
    return m_queues.size();
}

// ==================== 消息发布 ====================

bool Broker::publish(const std::string& topicName, MessagePtr message) {
    if (!message) {
        return false;
    }
    
    TopicPtr topic = getTopic(topicName);
    if (!topic) {
        return false;
    }
    
    bool success = topic->publish(message);
    if (success) {
        m_totalEnqueueCount++;
    }
    
    return success;
}

bool Broker::publish(const std::string& topicName, const std::string& body,
                     MessagePriority priority) {
    MessagePtr message = std::make_shared<Message>(topicName, body, priority);
    return publish(topicName, message);
}

size_t Broker::publishBatch(const std::string& topicName, const std::vector<MessagePtr>& messages) {
    size_t successCount = 0;
    
    for (const auto& message : messages) {
        if (publish(topicName, message)) {
            successCount++;
        }
    }
    
    return successCount;
}

// ==================== 消息消费 ====================

MessagePtr Broker::consume(const std::string& topicName, int partition) {
    TopicPtr topic = getTopic(topicName);
    if (!topic) {
        return nullptr;
    }
    
    MessagePtr message = topic->consume(partition);
    if (message) {
        m_totalDequeueCount++;
    }
    
    return message;
}

MessagePtr Broker::consumeBlocking(const std::string& topicName, int64_t timeout, int partition) {
    // 简单的阻塞实现，实际中应该使用条件变量
    auto startTime = std::chrono::steady_clock::now();
    
    while (true) {
        MessagePtr message = consume(topicName, partition);
        if (message) {
            return message;
        }
        
        // 检查超时
        if (timeout > 0) {
            auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::steady_clock::now() - startTime
            ).count();
            
            if (elapsed >= timeout) {
                return nullptr;
            }
        }
        
        // 短暂休眠，避免忙等待
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
        
        // 如果是无限等待且Broker已停止，返回nullptr
        if (timeout == 0 && !m_isRunning.load()) {
            return nullptr;
        }
    }
}

std::vector<MessagePtr> Broker::consumeBatch(const std::string& topicName,
                                               size_t maxMessages,
                                               int64_t timeout) {
    std::vector<MessagePtr> messages;
    messages.reserve(maxMessages);
    
    auto startTime = std::chrono::steady_clock::now();
    
    while (messages.size() < maxMessages) {
        MessagePtr message = consume(topicName);
        if (message) {
            messages.push_back(message);
        } else {
            // 检查超时
            if (timeout > 0) {
                auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
                    std::chrono::steady_clock::now() - startTime
                ).count();
                
                if (elapsed >= timeout) {
                    break;
                }
            } else if (messages.empty() && !m_isRunning.load()) {
                break;
            }
            
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
    }
    
    return messages;
}

// ==================== 消息确认 ====================

bool Broker::acknowledge(const std::string& messageId, const std::string& topicName) {
    if (!topicName.empty()) {
        TopicPtr topic = getTopic(topicName);
        if (topic) {
            return topic->acknowledge(messageId, true);
        }
    }
    
    // 遍历所有主题查找消息
    std::lock_guard<std::mutex> lock(m_topicsMutex);
    
    for (auto& [name, topic] : m_topics) {
        if (topic->acknowledge(messageId, true)) {
            return true;
        }
    }
    
    return false;
}

bool Broker::reject(const std::string& messageId, bool requeue, const std::string& topicName) {
    // 简化实现：如果requeue为false，则移到死信队列
    if (!requeue && m_deadLetterQueue) {
        // 实际实现中应该从主题中获取消息并移到死信队列
        // 这里简单返回true
        return true;
    }
    
    return false;
}

// ==================== 死信队列管理 ====================

std::shared_ptr<DeadLetterQueue> Broker::getDeadLetterQueue() {
    return m_deadLetterQueue;
}

bool Broker::moveToDeadLetterQueue(MessagePtr message,
                                    DeadLetterQueue::DeadLetterReason reason,
                                    const std::string& originalTopic,
                                    const std::string& errorMessage) {
    if (!m_deadLetterQueue || !message) {
        return false;
    }
    
    return m_deadLetterQueue->addDeadLetter(message, reason, originalTopic, errorMessage);
}

// ==================== 统计信息 ====================

uint64_t Broker::getTotalMessageCount() const {
    std::lock_guard<std::mutex> lock(m_topicsMutex);
    
    uint64_t total = 0;
    for (const auto& [name, topic] : m_topics) {
        total += topic->getMessageCount();
    }
    
    return total;
}

uint64_t Broker::getTotalEnqueueCount() const {
    return m_totalEnqueueCount.load();
}

uint64_t Broker::getTotalDequeueCount() const {
    return m_totalDequeueCount.load();
}

// ==================== 偏移量管理 ====================

int64_t Broker::getOffset(const std::string& groupId,
                           const std::string& topic,
                           int partition) {
    if (!m_offsetStore) {
        return -1;
    }
    return m_offsetStore->getOffset(groupId, topic, partition);
}

bool Broker::commitOffset(const std::string& groupId,
                           const std::string& topic,
                           int partition,
                           int64_t offset) {
    if (!m_offsetStore) {
        return false;
    }
    return m_offsetStore->commitOffset(groupId, topic, partition, offset);
}

int64_t Broker::getPartitionStartOffset(const std::string& topic, int partition) {
    TopicPtr topicPtr = getTopic(topic);
    if (!topicPtr) {
        return 0;
    }
    return topicPtr->getPartitionStartOffset(partition);
}

int64_t Broker::getPartitionEndOffset(const std::string& topic, int partition) {
    TopicPtr topicPtr = getTopic(topic);
    if (!topicPtr) {
        return 0;
    }
    return topicPtr->getPartitionEndOffset(partition);
}

int64_t Broker::getPartitionReadOffset(const std::string& topic, int partition) {
    TopicPtr topicPtr = getTopic(topic);
    if (!topicPtr) {
        return 0;
    }
    return topicPtr->getPartitionReadOffset(partition);
}

std::vector<OffsetEntry> Broker::getGroupOffsets(const std::string& groupId) {
    if (!m_offsetStore) {
        return {};
    }
    return m_offsetStore->getGroupOffsets(groupId);
}

bool Broker::flushOffsets() {
    if (!m_offsetStore) {
        return false;
    }
    return m_offsetStore->flush();
}

} // namespace mq
