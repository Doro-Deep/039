/**
 * @file Queue.cpp
 * @brief 高性能消息队列系统 - 队列类实现
 * 
 * 本文件实现了Queue、PriorityQueue、DelayQueue和DeadLetterQueue类的所有方法。
 * 
 * @author High Performance MQ Team
 * @version 1.0
 * @date 2026-04-29
 */

#include "Queue.h"
#include <algorithm>
#include <chrono>

namespace mq {

// ==================== Queue 类实现 ====================

Queue::Queue(const std::string& name, const QueueConfig& config)
    : m_config(config) {
    m_config.name = name;
    if (m_config.type == QueueType::NORMAL) {
        m_config.type = QueueType::NORMAL;
    }
}

bool Queue::canEnqueue(MessagePtr message) const {
    if (!message) {
        return false;
    }
    
    // 检查队列大小限制
    if (m_config.maxSize > 0 && m_messages.size() >= static_cast<size_t>(m_config.maxSize)) {
        return false;
    }
    
    return true;
}

void Queue::cleanExpiredMessages() {
    if (m_config.retentionTime <= 0) {
        return;
    }
    
    int64_t now = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
    
    auto it = m_messages.begin();
    while (it != m_messages.end()) {
        MessagePtr msg = *it;
        int64_t msgAge = now - msg->getTimestamp();
        
        if (msgAge > m_config.retentionTime || msg->isExpired()) {
            msg->setStatus(MessageStatus::EXPIRED);
            m_messageMap.erase(msg->getMessageId());
            it = m_messages.erase(it);
        } else {
            // 队列是有序的，一旦遇到未过期的消息，后面的也不会过期
            break;
        }
    }
}

bool Queue::enqueue(MessagePtr message) {
    if (!canEnqueue(message)) {
        return false;
    }
    
    std::lock_guard<std::mutex> lock(m_mutex);
    
    // 清理过期消息
    cleanExpiredMessages();
    
    // 检查是否可以入队（再次检查，因为清理后可能有变化）
    if (!canEnqueue(message)) {
        return false;
    }
    
    m_messages.push_back(message);
    m_messageMap[message->getMessageId()] = message;
    m_enqueueCount++;
    
    m_condVar.notify_one();
    
    return true;
}

MessagePtr Queue::dequeue() {
    std::lock_guard<std::mutex> lock(m_mutex);
    
    // 清理过期消息
    cleanExpiredMessages();
    
    if (m_messages.empty()) {
        return nullptr;
    }
    
    MessagePtr message = m_messages.front();
    m_messages.pop_front();
    // 注意：不从m_messageMap中删除，因为消息可能还需要确认
    m_dequeueCount++;
    
    return message;
}

MessagePtr Queue::dequeueBlocking(int64_t timeout) {
    std::unique_lock<std::mutex> lock(m_mutex);
    
    if (timeout == 0) {
        // 无限等待
        m_condVar.wait(lock, [this]() {
            return !m_messages.empty() || m_isClosed.load();
        });
    } else {
        // 等待指定时间
        auto now = std::chrono::system_clock::now();
        auto deadline = now + std::chrono::milliseconds(timeout);
        
        m_condVar.wait_until(lock, deadline, [this]() {
            return !m_messages.empty() || m_isClosed.load();
        });
    }
    
    if (m_messages.empty() || m_isClosed.load()) {
        return nullptr;
    }
    
    // 清理过期消息
    cleanExpiredMessages();
    
    if (m_messages.empty()) {
        return nullptr;
    }
    
    MessagePtr message = m_messages.front();
    m_messages.pop_front();
    m_dequeueCount++;
    
    return message;
}

MessagePtr Queue::peek() const {
    std::lock_guard<std::mutex> lock(m_mutex);
    
    if (m_messages.empty()) {
        return nullptr;
    }
    
    return m_messages.front();
}

size_t Queue::size() const {
    std::lock_guard<std::mutex> lock(m_mutex);
    return m_messages.size();
}

bool Queue::isEmpty() const {
    std::lock_guard<std::mutex> lock(m_mutex);
    return m_messages.empty();
}

void Queue::clear() {
    std::lock_guard<std::mutex> lock(m_mutex);
    m_messages.clear();
    m_messageMap.clear();
}

MessagePtr Queue::getMessageById(const std::string& messageId) {
    std::lock_guard<std::mutex> lock(m_mutex);
    
    auto it = m_messageMap.find(messageId);
    if (it != m_messageMap.end()) {
        return it->second;
    }
    
    return nullptr;
}

bool Queue::acknowledge(const std::string& messageId, bool success) {
    std::lock_guard<std::mutex> lock(m_mutex);
    
    auto it = m_messageMap.find(messageId);
    if (it == m_messageMap.end()) {
        return false;
    }
    
    MessagePtr message = it->second;
    
    if (success) {
        message->setStatus(MessageStatus::CONSUMED);
        // 消费成功后可以从映射中删除，释放内存
        m_messageMap.erase(it);
    } else {
        // 消费失败，检查是否可以重试
        if (message->canRetry()) {
            message->incrementRetryCount();
            message->setStatus(MessageStatus::RETRYING);
            // 将消息重新放回队列头部
            m_messages.push_front(message);
        } else {
            message->setStatus(MessageStatus::DEAD_LETTER);
            // 无法重试，从映射中删除
            m_messageMap.erase(it);
        }
    }
    
    return true;
}

// ==================== PriorityQueue 类实现 ====================

PriorityQueue::PriorityQueue(const std::string& name, const QueueConfig& config)
    : Queue(name, config) {
    m_config.type = QueueType::PRIORITY;
}

bool PriorityQueue::enqueue(MessagePtr message) {
    if (!canEnqueue(message)) {
        return false;
    }
    
    std::lock_guard<std::mutex> lock(m_mutex);
    
    m_priorityQueue.push(message);
    m_messageMap[message->getMessageId()] = message;
    m_enqueueCount++;
    
    m_condVar.notify_one();
    
    return true;
}

MessagePtr PriorityQueue::dequeue() {
    std::lock_guard<std::mutex> lock(m_mutex);
    
    if (m_priorityQueue.empty()) {
        return nullptr;
    }
    
    MessagePtr message = m_priorityQueue.top();
    m_priorityQueue.pop();
    m_dequeueCount++;
    
    return message;
}

MessagePtr PriorityQueue::peek() const {
    std::lock_guard<std::mutex> lock(m_mutex);
    
    if (m_priorityQueue.empty()) {
        return nullptr;
    }
    
    return m_priorityQueue.top();
}

size_t PriorityQueue::size() const {
    std::lock_guard<std::mutex> lock(m_mutex);
    return m_priorityQueue.size();
}

bool PriorityQueue::isEmpty() const {
    std::lock_guard<std::mutex> lock(m_mutex);
    return m_priorityQueue.empty();
}

void PriorityQueue::clear() {
    std::lock_guard<std::mutex> lock(m_mutex);
    
    while (!m_priorityQueue.empty()) {
        m_priorityQueue.pop();
    }
    m_messageMap.clear();
}

// ==================== DelayQueue 类实现 ====================

DelayQueue::DelayQueue(const std::string& name, const QueueConfig& config)
    : Queue(name, config) {
    m_config.type = QueueType::DELAY;
}

void DelayQueue::setDelay(MessagePtr message, int64_t delayMs) {
    if (!message) return;
    
    int64_t now = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
    
    message->setProperty("delay.available_time", std::to_string(now + delayMs));
}

int64_t DelayQueue::getAvailableTime(MessagePtr message) {
    if (!message) return 0;
    
    std::string availableTimeStr = message->getProperty("delay.available_time");
    if (availableTimeStr.empty()) {
        // 如果没有设置延迟时间，立即可用
        return message->getTimestamp();
    }
    
    try {
        return std::stoll(availableTimeStr);
    } catch (...) {
        return message->getTimestamp();
    }
}

bool DelayQueue::enqueue(MessagePtr message) {
    if (!canEnqueue(message)) {
        return false;
    }
    
    std::lock_guard<std::mutex> lock(m_mutex);
    
    // 如果消息没有设置延迟时间，默认使用当前时间（立即可用）
    std::string availableTimeStr = message->getProperty("delay.available_time");
    if (availableTimeStr.empty()) {
        setDelay(message, 0);
    }
    
    m_delayQueue.push(message);
    m_messageMap[message->getMessageId()] = message;
    m_enqueueCount++;
    
    m_condVar.notify_one();
    
    return true;
}

MessagePtr DelayQueue::getEarliestAvailable() const {
    if (m_delayQueue.empty()) {
        return nullptr;
    }
    
    MessagePtr topMsg = m_delayQueue.top();
    int64_t now = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
    
    int64_t availableTime = getAvailableTime(topMsg);
    if (now >= availableTime) {
        return topMsg;
    }
    
    return nullptr;
}

MessagePtr DelayQueue::dequeue() {
    std::lock_guard<std::mutex> lock(m_mutex);
    
    MessagePtr available = getEarliestAvailable();
    if (!available) {
        return nullptr;
    }
    
    m_delayQueue.pop();
    m_dequeueCount++;
    
    return available;
}

MessagePtr DelayQueue::dequeueBlocking(int64_t timeout) {
    std::unique_lock<std::mutex> lock(m_mutex);
    
    auto now = std::chrono::system_clock::now();
    auto deadline = timeout == 0 
        ? std::chrono::system_clock::time_point::max()
        : now + std::chrono::milliseconds(timeout);
    
    while (true) {
        if (m_delayQueue.empty()) {
            if (timeout == 0) {
                m_condVar.wait(lock);
            } else {
                auto status = m_condVar.wait_until(lock, deadline);
                if (status == std::cv_status::timeout) {
                    return nullptr;
                }
            }
        } else {
            MessagePtr topMsg = m_delayQueue.top();
            int64_t currentTime = std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::system_clock::now().time_since_epoch()).count();
            int64_t availableTime = getAvailableTime(topMsg);
            
            if (currentTime >= availableTime) {
                // 消息已可用
                m_delayQueue.pop();
                m_dequeueCount++;
                return topMsg;
            } else {
                // 等待直到消息可用或超时
                int64_t waitTime = availableTime - currentTime;
                if (timeout > 0) {
                    int64_t remainingTimeout = std::chrono::duration_cast<std::chrono::milliseconds>(
                        deadline - std::chrono::system_clock::now()).count();
                    waitTime = std::min(waitTime, remainingTimeout);
                }
                
                if (waitTime > 0) {
                    m_condVar.wait_for(lock, std::chrono::milliseconds(waitTime));
                } else {
                    return nullptr;
                }
            }
        }
    }
}

MessagePtr DelayQueue::peek() const {
    std::lock_guard<std::mutex> lock(m_mutex);
    return getEarliestAvailable();
}

size_t DelayQueue::size() const {
    std::lock_guard<std::mutex> lock(m_mutex);
    return m_delayQueue.size();
}

bool DelayQueue::isEmpty() const {
    std::lock_guard<std::mutex> lock(m_mutex);
    return m_delayQueue.empty();
}

void DelayQueue::clear() {
    std::lock_guard<std::mutex> lock(m_mutex);
    
    while (!m_delayQueue.empty()) {
        m_delayQueue.pop();
    }
    m_messageMap.clear();
}

// ==================== DeadLetterQueue 类实现 ====================

DeadLetterQueue::DeadLetterQueue(const std::string& name)
    : Queue(name) {
    m_config.type = QueueType::DEAD_LETTER;
}

bool DeadLetterQueue::addDeadLetter(MessagePtr message, DeadLetterReason reason,
                                     const std::string& originalTopic,
                                     const std::string& errorMessage) {
    if (!message) {
        return false;
    }
    
    std::lock_guard<std::mutex> lock(m_dlqMutex);
    
    // 记录死信信息
    DeadLetterInfo info;
    info.reason = reason;
    info.originalTopic = originalTopic;
    info.errorMessage = errorMessage;
    info.deadLetterTime = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
    
    m_deadLetterInfo[message->getMessageId()] = info;
    message->setStatus(MessageStatus::DEAD_LETTER);
    
    // 添加到队列
    return Queue::enqueue(message);
}

DeadLetterQueue::DeadLetterReason DeadLetterQueue::getDeadLetterReason(const std::string& messageId) const {
    std::lock_guard<std::mutex> lock(m_dlqMutex);
    
    auto it = m_deadLetterInfo.find(messageId);
    if (it != m_deadLetterInfo.end()) {
        return it->second.reason;
    }
    
    return DeadLetterReason::PROCESSING_ERROR;
}

std::string DeadLetterQueue::getOriginalTopic(const std::string& messageId) const {
    std::lock_guard<std::mutex> lock(m_dlqMutex);
    
    auto it = m_deadLetterInfo.find(messageId);
    if (it != m_deadLetterInfo.end()) {
        return it->second.originalTopic;
    }
    
    return "";
}

} // namespace mq
