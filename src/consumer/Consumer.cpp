/**
 * @file Consumer.cpp
 * @brief 高性能消息队列系统 - 消费者实现
 * 
 * 本文件实现了Consumer类的核心方法。
 * 
 * @author High Performance MQ Team
 * @version 1.0
 * @date 2026-04-29
 */

#include "Consumer.h"
#include <chrono>
#include <thread>

namespace mq {

// ==================== Consumer 实现 ====================

Consumer::Consumer(const ConsumerConfig& config)
    : m_config(config)
    , m_broker(nullptr) {
}

Consumer::~Consumer() {
    close();
}

bool Consumer::initialize() {
    if (m_state.load() != ConsumerState::UNINITIALIZED) {
        return true;
    }
    
    // 获取Broker实例
    m_broker = &Broker::getInstance();
    
    // 确保Broker已初始化（如果已初始化，则不做任何改变）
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
    
    // 初始化时从Broker加载已保存的偏移量
    if (!m_config.groupId.empty()) {
        std::lock_guard<std::mutex> lock(m_mutex);
        // 这里暂时不加载，因为不知道订阅的主题
        // 偏移量会在第一次消费或commit时处理
    }
    
    m_state.store(ConsumerState::RUNNING);
    m_lastAutoCommitTime = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()
    ).count();
    
    return true;
}

bool Consumer::initialize(const BrokerConfig& brokerConfig) {
    if (m_state.load() != ConsumerState::UNINITIALIZED) {
        return true;
    }
    
    // 获取Broker实例
    m_broker = &Broker::getInstance();
    
    // 确保Broker已初始化，使用传入的配置
    if (!m_broker->isInitialized()) {
        if (!m_broker->initialize(brokerConfig)) {
            return false;
        }
    }
    
    // 启动Broker（如果尚未启动）
    if (!m_broker->isRunning()) {
        m_broker->start();
    }
    
    m_state.store(ConsumerState::RUNNING);
    m_lastAutoCommitTime = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()
    ).count();
    
    return true;
}

void Consumer::close() {
    if (m_state.load() == ConsumerState::STOPPED) {
        return;
    }
    
    // 提交最后的偏移量
    if (m_config.enableAutoCommit) {
        commitSync();
    }
    
    // 取消订阅
    unsubscribe();
    
    m_state.store(ConsumerState::STOPPED);
}

void Consumer::subscribe(const std::string& topic) {
    if (m_state.load() != ConsumerState::RUNNING) {
        return;
    }
    
    std::lock_guard<std::mutex> lock(m_mutex);
    m_subscribedTopics.insert(topic);
}

void Consumer::subscribe(const std::vector<std::string>& topics) {
    if (m_state.load() != ConsumerState::RUNNING) {
        return;
    }
    
    std::lock_guard<std::mutex> lock(m_mutex);
    for (const auto& topic : topics) {
        m_subscribedTopics.insert(topic);
    }
}

void Consumer::subscribe(const std::vector<std::string>& topics,
                          std::shared_ptr<ConsumerRebalanceListener> listener) {
    subscribe(topics);
    m_rebalanceListener = listener;
}

void Consumer::unsubscribe() {
    std::lock_guard<std::mutex> lock(m_mutex);
    m_subscribedTopics.clear();
    m_assignedPartitions.clear();
}

void Consumer::assign(const std::vector<std::pair<std::string, int>>& partitions) {
    if (m_state.load() != ConsumerState::RUNNING) {
        return;
    }
    
    std::lock_guard<std::mutex> lock(m_mutex);
    m_assignedPartitions = partitions;
    
    // 清除订阅的主题
    m_subscribedTopics.clear();
    for (const auto& [topic, partition] : partitions) {
        m_subscribedTopics.insert(topic);
    }
}

ConsumerRecord Consumer::processMessage(MessagePtr message) {
    if (!message) {
        return ConsumerRecord();
    }
    
    ConsumerRecord record(message);
    
    // 更新位置
    const std::string& topic = message->getTopic();
    m_position[topic][0]++;  // 简化：使用分区0
    
    m_consumedCount++;
    
    return record;
}

bool Consumer::shouldFilter(MessagePtr message) {
    if (!m_filter || !message) {
        return false;
    }
    
    return !m_filter->matches(message);
}

void Consumer::maybeAutoCommit() {
    if (!m_config.enableAutoCommit) {
        return;
    }
    
    int64_t now = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()
    ).count();
    
    if (now - m_lastAutoCommitTime >= m_config.autoCommitIntervalMs) {
        commitAsync();
        m_lastAutoCommitTime = now;
    }
}

std::vector<ConsumerRecord> Consumer::poll(int64_t timeout) {
    if (m_state.load() != ConsumerState::RUNNING) {
        return {};
    }
    
    std::vector<ConsumerRecord> records;
    
    auto startTime = std::chrono::steady_clock::now();
    size_t recordsFetched = 0;
    
    while (recordsFetched < m_config.maxPollRecords) {
        // 检查超时
        if (timeout > 0) {
            auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::steady_clock::now() - startTime
            ).count();
            
            if (elapsed >= timeout) {
                break;
            }
        }
        
        bool hasMessage = false;
        
        // 从订阅的主题消费消息
        std::lock_guard<std::mutex> lock(m_mutex);
        
        for (const auto& topic : m_subscribedTopics) {
            // 检查是否暂停
            bool isPaused = false;
            for (const auto& [pausedTopic, partition] : m_pausedPartitions) {
                if (pausedTopic == topic) {
                    isPaused = true;
                    break;
                }
            }
            
            if (isPaused) {
                continue;
            }
            
            MessagePtr message = m_broker->consume(topic);
            if (message) {
                // 检查过滤
                if (shouldFilter(message)) {
                    continue;
                }
                
                ConsumerRecord record = processMessage(message);
                records.push_back(record);
                recordsFetched++;
                hasMessage = true;
                
                if (recordsFetched >= m_config.maxPollRecords) {
                    break;
                }
            }
        }
        
        // 检查是否需要自动提交
        maybeAutoCommit();
        
        if (!hasMessage && timeout == 0) {
            // 无限等待，短暂休眠
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        } else if (!hasMessage) {
            // 没有消息且有超时限制，等待一下再检查
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
    }
    
    return records;
}

ConsumerRecord Consumer::consume(int64_t timeout) {
    std::vector<ConsumerRecord> records = poll(timeout);
    if (records.empty()) {
        return ConsumerRecord();
    }
    return records[0];
}

void Consumer::commitSync() {
    if (m_state.load() != ConsumerState::RUNNING) {
        return;
    }
    
    std::lock_guard<std::mutex> lock(m_mutex);
    
    // 将当前位置作为已提交位置
    for (const auto& [topic, partitions] : m_position) {
        for (const auto& [partition, offset] : partitions) {
            m_committed[topic][partition] = offset;
            m_committedCount++;
            
            // 如果有消费者组ID，提交到Broker进行持久化
            if (!m_config.groupId.empty() && m_broker) {
                m_broker->commitOffset(m_config.groupId, topic, partition, offset);
            }
        }
    }
}

void Consumer::commitSync(const std::unordered_map<std::string, 
                        std::unordered_map<int, int64_t>>& offsets) {
    if (m_state.load() != ConsumerState::RUNNING) {
        return;
    }
    
    std::lock_guard<std::mutex> lock(m_mutex);
    
    for (const auto& [topic, partitions] : offsets) {
        for (const auto& [partition, offset] : partitions) {
            m_committed[topic][partition] = offset;
            m_committedCount++;
            
            // 如果有消费者组ID，提交到Broker进行持久化
            if (!m_config.groupId.empty() && m_broker) {
                m_broker->commitOffset(m_config.groupId, topic, partition, offset);
            }
        }
    }
}

void Consumer::commitAsync() {
    commitSync();  // 简化实现：同步提交
}

void Consumer::commitAsync(std::function<void(const std::unordered_map<std::string,
                              std::unordered_map<int, int64_t>>&,
                              const std::string&)> callback) {
    commitSync();
    if (callback) {
        callback(m_committed, "");
    }
}

void Consumer::seek(const std::string& topic, int partition, int64_t offset) {
    std::lock_guard<std::mutex> lock(m_mutex);
    m_position[topic][partition] = offset;
}

void Consumer::seekToBeginning(const std::string& topic, int partition) {
    seek(topic, partition, 0);
}

void Consumer::seekToEnd(const std::string& topic, int partition) {
    if (!m_broker) {
        // 如果没有Broker，使用默认值0
        seek(topic, partition, 0);
        return;
    }
    
    // 从Broker获取真实的末尾偏移量
    int64_t endOffset = m_broker->getPartitionEndOffset(topic, partition);
    seek(topic, partition, endOffset);
}

int64_t Consumer::position(const std::string& topic, int partition) {
    std::lock_guard<std::mutex> lock(m_mutex);
    
    auto topicIt = m_position.find(topic);
    if (topicIt == m_position.end()) {
        return 0;
    }
    
    auto partitionIt = topicIt->second.find(partition);
    if (partitionIt == topicIt->second.end()) {
        return 0;
    }
    
    return partitionIt->second;
}

int64_t Consumer::committed(const std::string& topic, int partition, int64_t timeout) {
    std::lock_guard<std::mutex> lock(m_mutex);
    
    auto topicIt = m_committed.find(topic);
    if (topicIt == m_committed.end()) {
        return -1;
    }
    
    auto partitionIt = topicIt->second.find(partition);
    if (partitionIt == topicIt->second.end()) {
        return -1;
    }
    
    return partitionIt->second;
}

void Consumer::pause(const std::vector<std::pair<std::string, int>>& partitions) {
    std::lock_guard<std::mutex> lock(m_mutex);
    
    for (const auto& partition : partitions) {
        m_pausedPartitions.push_back(partition);
    }
}

void Consumer::resume(const std::vector<std::pair<std::string, int>>& partitions) {
    std::lock_guard<std::mutex> lock(m_mutex);
    
    for (const auto& toRemove : partitions) {
        auto it = std::remove_if(m_pausedPartitions.begin(), m_pausedPartitions.end(),
            [&toRemove](const std::pair<std::string, int>& p) {
                return p.first == toRemove.first && p.second == toRemove.second;
            });
        m_pausedPartitions.erase(it, m_pausedPartitions.end());
    }
}

std::vector<std::pair<std::string, int>> Consumer::paused() {
    std::lock_guard<std::mutex> lock(m_mutex);
    return m_pausedPartitions;
}

void Consumer::setFilter(MessageFilterPtr filter) {
    m_filter = filter;
}

std::unordered_set<std::string> Consumer::subscription() const {
    std::lock_guard<std::mutex> lock(m_mutex);
    return m_subscribedTopics;
}

std::vector<std::pair<std::string, int>> Consumer::assignment() const {
    std::lock_guard<std::mutex> lock(m_mutex);
    return m_assignedPartitions;
}

} // namespace mq
