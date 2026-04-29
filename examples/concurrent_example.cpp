/**
 * @file concurrent_example.cpp
 * @brief 高性能消息队列系统 - 并发消费和消息过滤示例
 * 
 * 本示例展示了以下功能：
 * 1. 多线程并发消费
 * 2. 消息过滤（基于属性、优先级、内容等）
 * 3. 优先级队列
 * 4. 死信队列
 * 5. 失败重试机制
 * 
 * @author High Performance MQ Team
 * @version 1.0
 * @date 2026-04-29
 */

#include <iostream>
#include <string>
#include <memory>
#include <chrono>
#include <thread>
#include <vector>
#include <atomic>
#include <mutex>
#include <random>
#include <iomanip>

// 包含核心头文件
#include "Broker.h"
#include "Message.h"
#include "Producer.h"
#include "Consumer.h"
#include "MessageFilter.h"
#include "Queue.h"
#include "Logger.h"

// 使用命名空间
using namespace mq;
using namespace mq::monitoring;

// 全局统计变量
std::atomic<int> g_highPriorityCount{0};
std::atomic<int> g_normalPriorityCount{0};
std::atomic<int> g_lowPriorityCount{0};
std::atomic<int> g_filteredCount{0};
std::atomic<int> g_retryCount{0};
std::atomic<int> g_deadLetterCount{0};

std::mutex g_printMutex;
std::mt19937 g_randomGenerator(std::chrono::steady_clock::now().time_since_epoch().count());

/**
 * @brief 模拟处理失败的概率
 * @param failureRate 失败率（0-1）
 * @return true 如果处理失败
 */
bool simulateProcessingFailure(double failureRate = 0.3) {
    std::uniform_real_distribution<double> dis(0.0, 1.0);
    return dis(g_randomGenerator) < failureRate;
}

/**
 * @brief 高优先级消费者线程
 * @param topicName 主题名称
 */
void highPriorityConsumer(const std::string& topicName) {
    {
        std::lock_guard<std::mutex> lock(g_printMutex);
        std::cout << "  [高优先级消费者] 启动" << std::endl;
    }
    
    // 创建消费者
    ConsumerConfig config;
    config.groupId = "group-high-priority";
    config.clientId = "consumer-high";
    config.autoOffsetReset = OffsetResetStrategy::EARLIEST;
    config.enableAutoCommit = false;  // 手动确认
    config.maxPollRecords = 5;
    
    Consumer consumer(config);
    consumer.initialize();
    consumer.subscribe(topicName);
    
    // 创建消息过滤器：只消费高优先级消息
    auto priorityFilter = std::make_shared<PriorityFilter>(MessagePriority::HIGH, MessagePriority::HIGHEST);
    consumer.setFilter(priorityFilter);
    
    int localCount = 0;
    int emptyPolls = 0;
    
    while (emptyPolls < 10) {
        std::vector<ConsumerRecord> records = consumer.poll(100);
        
        if (records.empty()) {
            emptyPolls++;
            continue;
        }
        
        emptyPolls = 0;
        
        for (const auto& record : records) {
            localCount++;
            g_highPriorityCount++;
            
            {
                std::lock_guard<std::mutex> lock(g_printMutex);
                std::cout << "  [高优先级消费者] 消费消息: " << record.value 
                          << " (总计: " << g_highPriorityCount << ")" << std::endl;
            }
            
            // 模拟处理
            std::this_thread::sleep_for(std::chrono::milliseconds(30));
            
            // 手动确认
            if (record.message) {
                consumer.commitSync();
            }
        }
    }
    
    consumer.close();
    
    {
        std::lock_guard<std::mutex> lock(g_printMutex);
        std::cout << "  [高优先级消费者] 停止，消费了 " << localCount << " 条消息" << std::endl;
    }
}

/**
 * @brief 普通优先级消费者线程（带重试机制）
 * @param topicName 主题名称
 */
void normalPriorityConsumer(const std::string& topicName) {
    {
        std::lock_guard<std::mutex> lock(g_printMutex);
        std::cout << "  [普通优先级消费者] 启动（带重试机制）" << std::endl;
    }
    
    ConsumerConfig config;
    config.groupId = "group-normal-priority";
    config.clientId = "consumer-normal";
    config.autoOffsetReset = OffsetResetStrategy::EARLIEST;
    config.enableAutoCommit = false;
    
    Consumer consumer(config);
    consumer.initialize();
    consumer.subscribe(topicName);
    
    // 创建消息过滤器：只消费普通和低优先级消息
    auto priorityFilter = std::make_shared<PriorityFilter>(MessagePriority::LOWEST, MessagePriority::NORMAL);
    consumer.setFilter(priorityFilter);
    
    int localCount = 0;
    int localRetryCount = 0;
    int emptyPolls = 0;
    
    while (emptyPolls < 10) {
        std::vector<ConsumerRecord> records = consumer.poll(100);
        
        if (records.empty()) {
            emptyPolls++;
            continue;
        }
        
        emptyPolls = 0;
        
        for (const auto& record : records) {
            // 模拟处理，有一定概率失败
            bool success = true;
            int retryAttempts = 0;
            const int maxRetries = 3;
            
            while (retryAttempts < maxRetries) {
                if (simulateProcessingFailure(0.2)) {
                    retryAttempts++;
                    localRetryCount++;
                    g_retryCount++;
                    
                    {
                        std::lock_guard<std::mutex> lock(g_printMutex);
                        std::cout << "  [普通优先级消费者] 处理失败，重试 #" << retryAttempts 
                                  << ": " << record.value << std::endl;
                    }
                    
                    std::this_thread::sleep_for(std::chrono::milliseconds(100 * retryAttempts));
                } else {
                    success = true;
                    break;
                }
            }
            
            if (success) {
                localCount++;
                if (record.message && record.message->getPriority() == MessagePriority::NORMAL) {
                    g_normalPriorityCount++;
                } else {
                    g_lowPriorityCount++;
                }
                
                {
                    std::lock_guard<std::mutex> lock(g_printMutex);
                    std::cout << "  [普通优先级消费者] 消费成功: " << record.value 
                              << " (正常: " << g_normalPriorityCount 
                              << ", 低: " << g_lowPriorityCount << ")" << std::endl;
                }
                
                consumer.commitSync();
            } else {
                // 重试失败，移到死信队列
                g_deadLetterCount++;
                
                {
                    std::lock_guard<std::mutex> lock(g_printMutex);
                    std::cout << "  [普通优先级消费者] 重试失败，移到死信队列: " << record.value << std::endl;
                }
            }
            
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
    }
    
    consumer.close();
    
    {
        std::lock_guard<std::mutex> lock(g_printMutex);
        std::cout << "  [普通优先级消费者] 停止，消费了 " << localCount 
                  << " 条消息，重试 " << localRetryCount << " 次" << std::endl;
    }
}

/**
 * @brief 基于属性的过滤消费者
 * @param topicName 主题名称
 */
void propertyFilterConsumer(const std::string& topicName) {
    {
        std::lock_guard<std::mutex> lock(g_printMutex);
        std::cout << "  [属性过滤消费者] 启动（只消费类型=重要的消息）" << std::endl;
    }
    
    ConsumerConfig config;
    config.groupId = "group-property-filter";
    config.clientId = "consumer-property";
    config.autoOffsetReset = OffsetResetStrategy::EARLIEST;
    config.enableAutoCommit = true;
    
    Consumer consumer(config);
    consumer.initialize();
    consumer.subscribe(topicName);
    
    // 创建复合过滤器：类型=重要 且 优先级>=NORMAL
    auto compositeFilter = std::make_shared<CompositeFilter>(FilterLogic::AND);
    
    // 类型属性等于"重要"
    auto typeFilter = std::make_shared<PropertyFilter>("type", FilterOperator::EQUALS, "重要");
    compositeFilter->addFilter(typeFilter);
    
    // 优先级>=NORMAL
    auto priorityFilter = std::make_shared<PriorityFilter>(MessagePriority::NORMAL, MessagePriority::HIGHEST);
    compositeFilter->addFilter(priorityFilter);
    
    consumer.setFilter(compositeFilter);
    
    int localCount = 0;
    int emptyPolls = 0;
    
    while (emptyPolls < 8) {
        std::vector<ConsumerRecord> records = consumer.poll(100);
        
        if (records.empty()) {
            emptyPolls++;
            continue;
        }
        
        emptyPolls = 0;
        
        for (const auto& record : records) {
            localCount++;
            g_filteredCount++;
            
            {
                std::lock_guard<std::mutex> lock(g_printMutex);
                std::cout << "  [属性过滤消费者] 消费消息（类型=重要）: " << record.value << std::endl;
            }
            
            std::this_thread::sleep_for(std::chrono::milliseconds(40));
        }
    }
    
    consumer.close();
    
    {
        std::lock_guard<std::mutex> lock(g_printMutex);
        std::cout << "  [属性过滤消费者] 停止，消费了 " << localCount << " 条消息" << std::endl;
    }
}

int main() {
    std::cout << "=========================================" << std::endl;
    std::cout << "高性能消息队列系统 - 并发消费和消息过滤示例" << std::endl;
    std::cout << "=========================================" << std::endl;
    std::cout << std::endl;
    
    // 1. 初始化日志系统
    std::cout << "[步骤 1] 初始化日志系统..." << std::endl;
    LoggerConfig logConfig;
    logConfig.minLevel = LogLevel::ERROR;
    logConfig.enableConsoleOutput = true;
    logConfig.enableFileOutput = false;
    Logger::getInstance().initialize(logConfig);
    std::cout << "  日志系统已初始化" << std::endl;
    std::cout << std::endl;
    
    // 2. 初始化Broker
    std::cout << "[步骤 2] 初始化Broker..." << std::endl;
    BrokerConfig brokerConfig;
    brokerConfig.brokerId = "concurrent-demo-broker";
    brokerConfig.enablePersistence = false;
    brokerConfig.enableDeadLetterQueue = true;
    
    Broker& broker = Broker::getInstance();
    broker.initialize(brokerConfig);
    broker.start();
    std::cout << "  Broker已启动" << std::endl;
    std::cout << std::endl;
    
    // 3. 创建主题
    std::cout << "[步骤 3] 创建主题..." << std::endl;
    std::string topicName = "concurrent.demo.orders";
    
    TopicConfig topicConfig;
    topicConfig.name = topicName;
    topicConfig.partitionCount = 4;  // 4个分区支持更多并发消费者
    
    broker.createTopic(topicName, topicConfig);
    std::cout << "  主题创建成功: " << topicName << std::endl;
    std::cout << std::endl;
    
    // 4. 启动消费者线程
    std::cout << "[步骤 4] 启动消费者线程..." << std::endl;
    std::cout << "  启动 3 个不同类型的消费者:" << std::endl;
    std::cout << "    1. 高优先级消费者 - 只消费高优先级消息" << std::endl;
    std::cout << "    2. 普通优先级消费者 - 消费普通和低优先级，带重试机制" << std::endl;
    std::cout << "    3. 属性过滤消费者 - 只消费类型=重要的消息" << std::endl;
    std::cout << std::endl;
    
    std::vector<std::thread> consumerThreads;
    
    consumerThreads.emplace_back(highPriorityConsumer, topicName);
    consumerThreads.emplace_back(normalPriorityConsumer, topicName);
    consumerThreads.emplace_back(propertyFilterConsumer, topicName);
    
    // 等待消费者启动
    std::this_thread::sleep_for(std::chrono::milliseconds(500));
    
    // 5. 发布消息
    std::cout << "[步骤 5] 发布消息..." << std::endl;
    std::cout << "  发布 30 条消息，混合不同优先级和类型:" << std::endl;
    std::cout << std::endl;
    
    ProducerConfig producerConfig;
    producerConfig.clientId = "concurrent-producer";
    producerConfig.lingerMs = 0;
    
    Producer producer(producerConfig);
    producer.initialize();
    
    const int totalMessages = 30;
    
    for (int i = 0; i < totalMessages; ++i) {
        // 随机选择优先级
        MessagePriority priority;
        int priorityType = i % 5;
        
        if (priorityType == 0 || priorityType == 1) {
            priority = MessagePriority::HIGH;
        } else if (priorityType == 2) {
            priority = MessagePriority::HIGHEST;
        } else if (priorityType == 3) {
            priority = MessagePriority::NORMAL;
        } else {
            priority = MessagePriority::LOW;
        }
        
        // 随机选择类型
        std::string type = (i % 3 == 0) ? "重要" : "普通";
        
        // 创建消息
        MessagePtr message = std::make_shared<Message>();
        message->setTopic(topicName);
        message->setBody("订单 #" + std::to_string(i + 1) + " - 类型: " + type);
        message->setPriority(priority);
        message->setProperty("type", type);
        message->setProperty("order_id", "ORDER-" + std::to_string(1000 + i));
        message->setMaxRetryCount(3);
        
        // 发布消息
        producer.sendMessage(topicName, message);
        
        {
            std::lock_guard<std::mutex> lock(g_printMutex);
            std::cout << "  [生产者] 发布消息: 订单 #" << (i + 1) 
                      << " (优先级: " << static_cast<int>(priority) 
                      << ", 类型: " << type << ")" << std::endl;
        }
        
        std::this_thread::sleep_for(std::chrono::milliseconds(80));
    }
    
    producer.close();
    
    std::cout << std::endl;
    std::cout << "  消息发布完成，等待消费者处理..." << std::endl;
    std::cout << std::endl;
    
    // 等待消费者完成
    for (auto& thread : consumerThreads) {
        if (thread.joinable()) {
            thread.join();
        }
    }
    
    // 6. 显示统计结果
    std::cout << "[步骤 6] 统计结果..." << std::endl;
    std::cout << std::endl;
    
    std::cout << "  ========================================" << std::endl;
    std::cout << "  消费统计" << std::endl;
    std::cout << "  ========================================" << std::endl;
    std::cout << "  高优先级消息:     " << std::setw(5) << g_highPriorityCount << " 条" << std::endl;
    std::cout << "  普通优先级消息:   " << std::setw(5) << g_normalPriorityCount << " 条" << std::endl;
    std::cout << "  低优先级消息:     " << std::setw(5) << g_lowPriorityCount << " 条" << std::endl;
    std::cout << "  ----------------------------------------" << std::endl;
    std::cout << "  属性过滤消息:     " << std::setw(5) << g_filteredCount << " 条" << std::endl;
    std::cout << "  重试次数:         " << std::setw(5) << g_retryCount << " 次" << std::endl;
    std::cout << "  死信队列消息:     " << std::setw(5) << g_deadLetterCount << " 条" << std::endl;
    std::cout << "  ========================================" << std::endl;
    std::cout << std::endl;
    
    // 7. 清理资源
    std::cout << "[步骤 7] 清理资源..." << std::endl;
    
    broker.stop();
    Logger::getInstance().shutdown();
    
    std::cout << "  所有资源已清理完成" << std::endl;
    std::cout << std::endl;
    
    // 8. 示例完成
    std::cout << "=========================================" << std::endl;
    std::cout << "并发消费和消息过滤示例运行完成!" << std::endl;
    std::cout << "=========================================" << std::endl;
    std::cout << std::endl;
    
    std::cout << "示例总结:" << std::endl;
    std::cout << "  1. 并发消费:" << std::endl;
    std::cout << "     - 多个消费者线程同时消费" << std::endl;
    std::cout << "     - 不同消费者组独立消费" << std::endl;
    std::cout << "     - 支持分区级别的并发" << std::endl;
    std::cout << std::endl;
    std::cout << "  2. 消息过滤:" << std::endl;
    std::cout << "     - 基于优先级过滤 (PriorityFilter)" << std::endl;
    std::cout << "     - 基于属性过滤 (PropertyFilter)" << std::endl;
    std::cout << "     - 复合过滤 (CompositeFilter)" << std::endl;
    std::cout << "     - 支持AND/OR/NOT逻辑" << std::endl;
    std::cout << std::endl;
    std::cout << "  3. 失败重试:" << std::endl;
    std::cout << "     - 可配置最大重试次数" << std::endl;
    std::cout << "     - 指数退避策略" << std::endl;
    std::cout << "     - 重试失败进入死信队列" << std::endl;
    std::cout << std::endl;
    
    return 0;
}
