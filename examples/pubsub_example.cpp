/**
 * @file pubsub_example.cpp
 * @brief 高性能消息队列系统 - 发布订阅模式示例
 * 
 * 本示例展示了发布订阅模式的使用方法：
 * 1. 多个消费者订阅同一个主题
 * 2. 生产者发布消息
 * 3. 多个消费者并发消费消息
 * 4. 演示消息广播和负载均衡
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

// 包含核心头文件
#include "Broker.h"
#include "Message.h"
#include "Producer.h"
#include "Consumer.h"
#include "Logger.h"

// 使用命名空间
using namespace mq;
using namespace mq::monitoring;

// 全局变量用于统计
std::atomic<int> g_totalConsumed{0};
std::mutex g_printMutex;

/**
 * @brief 消费者线程函数
 * @param consumerId 消费者ID
 * @param topicName 主题名称
 * @param groupId 消费者组ID
 * @param runTime 运行时间（毫秒）
 */
void consumerThread(int consumerId, const std::string& topicName, 
                     const std::string& groupId, int64_t runTime) {
    std::lock_guard<std::mutex> lock(g_printMutex);
    std::cout << "  [消费者 " << consumerId << "] 启动，组ID: " << groupId << std::endl;
    
    // 创建消费者配置
    ConsumerConfig consumerConfig;
    consumerConfig.groupId = groupId;
    consumerConfig.clientId = "consumer-" + std::to_string(consumerId);
    consumerConfig.autoOffsetReset = OffsetResetStrategy::EARLIEST;
    consumerConfig.enableAutoCommit = true;
    consumerConfig.autoCommitIntervalMs = 1000;
    consumerConfig.maxPollRecords = 10;
    
    // 创建消费者
    Consumer consumer(consumerConfig);
    if (!consumer.initialize()) {
        std::cerr << "  [消费者 " << consumerId << "] 初始化失败!" << std::endl;
        return;
    }
    
    // 订阅主题
    consumer.subscribe(topicName);
    
    // 记录开始时间
    auto startTime = std::chrono::steady_clock::now();
    int localConsumed = 0;
    int emptyPolls = 0;
    
    while (true) {
        // 检查运行时间
        auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - startTime
        ).count();
        
        if (elapsed >= runTime && emptyPolls > 3) {
            break;
        }
        
        // 轮询消息
        std::vector<ConsumerRecord> records = consumer.poll(100);
        
        if (records.empty()) {
            emptyPolls++;
            continue;
        }
        
        emptyPolls = 0;
        
        // 处理消息
        for (const auto& record : records) {
            localConsumed++;
            g_totalConsumed++;
            
            {
                std::lock_guard<std::mutex> lock(g_printMutex);
                std::cout << "  [消费者 " << consumerId << "] 消费消息: " << record.value 
                          << " (总计: " << g_totalConsumed << ")" << std::endl;
            }
            
            // 模拟处理时间
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }
    }
    
    // 关闭消费者
    consumer.close();
    
    {
        std::lock_guard<std::mutex> lock(g_printMutex);
        std::cout << "  [消费者 " << consumerId << "] 停止，消费了 " << localConsumed << " 条消息" << std::endl;
    }
}

int main() {
    std::cout << "=========================================" << std::endl;
    std::cout << "高性能消息队列系统 - 发布订阅模式示例" << std::endl;
    std::cout << "=========================================" << std::endl;
    std::cout << std::endl;
    
    // 1. 初始化日志系统
    std::cout << "[步骤 1] 初始化日志系统..." << std::endl;
    LoggerConfig logConfig;
    logConfig.minLevel = LogLevel::WARN;  // 只显示警告及以上级别
    logConfig.enableConsoleOutput = true;
    logConfig.enableFileOutput = false;
    Logger::getInstance().initialize(logConfig);
    std::cout << "  日志系统已初始化" << std::endl;
    std::cout << std::endl;
    
    // 2. 初始化Broker
    std::cout << "[步骤 2] 初始化Broker..." << std::endl;
    BrokerConfig brokerConfig;
    brokerConfig.brokerId = "pubsub-demo-broker";
    brokerConfig.enablePersistence = false;
    brokerConfig.enableAutoCreateTopic = true;
    
    Broker& broker = Broker::getInstance();
    broker.initialize(brokerConfig);
    broker.start();
    std::cout << "  Broker已启动" << std::endl;
    std::cout << std::endl;
    
    // 3. 创建主题
    std::cout << "[步骤 3] 创建主题..." << std::endl;
    std::string topicName = "pubsub.demo.notifications";
    
    TopicConfig topicConfig;
    topicConfig.name = topicName;
    topicConfig.partitionCount = 4;  // 4个分区，支持更多消费者
    topicConfig.isPersistent = false;
    
    broker.createTopic(topicName, topicConfig);
    std::cout << "  主题创建成功: " << topicName << " (分区数: " << topicConfig.partitionCount << ")" << std::endl;
    std::cout << std::endl;
    
    // 4. 演示场景1：同一消费者组的多个消费者（负载均衡）
    std::cout << "[场景 1] 同一消费者组 - 负载均衡模式" << std::endl;
    std::cout << "  说明: 同一消费者组的消费者会分担消息消费，每条消息只被一个消费者消费" << std::endl;
    std::cout << std::endl;
    
    const int consumerCount = 3;
    const int messageCount = 15;
    const int64_t runTime = 5000;  // 5秒
    
    std::cout << "  启动 " << consumerCount << " 个消费者（同一消费者组）..." << std::endl;
    
    // 启动消费者线程
    std::vector<std::thread> consumerThreads;
    g_totalConsumed = 0;
    
    for (int i = 0; i < consumerCount; ++i) {
        consumerThreads.emplace_back(consumerThread, i + 1, topicName, 
                                      "group-load-balance", runTime);
    }
    
    // 等待消费者启动
    std::this_thread::sleep_for(std::chrono::milliseconds(500));
    
    std::cout << std::endl;
    std::cout << "  启动生产者，发布 " << messageCount << " 条消息..." << std::endl;
    
    // 创建生产者
    ProducerConfig producerConfig;
    producerConfig.clientId = "pubsub-producer";
    producerConfig.lingerMs = 0;  // 立即发送
    
    Producer producer(producerConfig);
    producer.initialize();
    
    // 发布消息
    for (int i = 0; i < messageCount; ++i) {
        std::string messageBody = "通知消息 #" + std::to_string(i + 1) + 
                                   " - 类型: " + (i % 2 == 0 ? "重要" : "普通");
        
        producer.send(topicName, messageBody, 
                      i % 2 == 0 ? MessagePriority::HIGH : MessagePriority::NORMAL);
        
        {
            std::lock_guard<std::mutex> lock(g_printMutex);
            std::cout << "  [生产者] 发布消息: " << messageBody << std::endl;
        }
        
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
    
    producer.close();
    
    std::cout << std::endl;
    std::cout << "  等待消费者处理完成..." << std::endl;
    
    // 等待消费者线程结束
    for (auto& thread : consumerThreads) {
        if (thread.joinable()) {
            thread.join();
        }
    }
    
    std::cout << std::endl;
    std::cout << "  [场景 1 结果]" << std::endl;
    std::cout << "    发布消息数: " << messageCount << std::endl;
    std::cout << "    消费消息数: " << g_totalConsumed << std::endl;
    std::cout << "    消费者数: " << consumerCount << std::endl;
    std::cout << "    模式: 负载均衡（每条消息只被一个消费者消费）" << std::endl;
    std::cout << std::endl;
    
    // 5. 演示场景2：不同消费者组（广播模式）
    std::cout << "[场景 2] 不同消费者组 - 广播模式" << std::endl;
    std::cout << "  说明: 不同消费者组的消费者会各自消费所有消息，实现广播效果" << std::endl;
    std::cout << std::endl;
    
    const int groupCount = 2;
    const int consumersPerGroup = 2;
    const int broadcastMessageCount = 5;
    
    std::cout << "  启动 " << consumersPerGroup << " 个消费者组，每组 " << consumersPerGroup << " 个消费者..." << std::endl;
    std::cout << std::endl;
    
    // 重置统计
    g_totalConsumed = 0;
    
    // 为每个消费者组创建消费者
    std::vector<std::thread> broadcastThreads;
    
    for (int group = 0; group < groupCount; ++group) {
        std::string groupId = "group-broadcast-" + std::to_string(group + 1);
        
        for (int consumer = 0; consumer < consumersPerGroup; ++consumer) {
            int consumerId = group * consumersPerGroup + consumer + 10;
            broadcastThreads.emplace_back(consumerThread, consumerId, topicName,
                                          groupId, runTime);
        }
    }
    
    // 等待消费者启动
    std::this_thread::sleep_for(std::chrono::milliseconds(500));
    
    std::cout << std::endl;
    std::cout << "  启动生产者，发布 " << broadcastMessageCount << " 条广播消息..." << std::endl;
    
    // 创建新的生产者
    Producer broadcastProducer;
    broadcastProducer.initialize();
    
    for (int i = 0; i < broadcastMessageCount; ++i) {
        std::string messageBody = "广播消息 #" + std::to_string(i + 1) + 
                                   " - 所有消费者组都应该收到";
        
        broadcastProducer.send(topicName, messageBody, MessagePriority::HIGHEST);
        
        {
            std::lock_guard<std::mutex> lock(g_printMutex);
            std::cout << "  [生产者] 发布广播消息: " << messageBody << std::endl;
        }
        
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
    }
    
    broadcastProducer.close();
    
    std::cout << std::endl;
    std::cout << "  等待消费者处理完成..." << std::endl;
    
    // 等待消费者线程结束
    for (auto& thread : broadcastThreads) {
        if (thread.joinable()) {
            thread.join();
        }
    }
    
    std::cout << std::endl;
    std::cout << "  [场景 2 结果]" << std::endl;
    std::cout << "    发布消息数: " << broadcastMessageCount << std::endl;
    std::cout << "    消费者组数: " << groupCount << std::endl;
    std::cout << "    每组消费者数: " << consumersPerGroup << std::endl;
    std::cout << "    总消费消息数: " << g_totalConsumed << std::endl;
    std::cout << "    模式: 广播（每个消费者组独立消费所有消息）" << std::endl;
    std::cout << "    说明: 理想情况下，每组应该消费 " << broadcastMessageCount 
              << " 条消息（负载均衡到组内消费者）" << std::endl;
    std::cout << std::endl;
    
    // 6. 清理资源
    std::cout << "[步骤 4] 清理资源..." << std::endl;
    
    broker.stop();
    Logger::getInstance().shutdown();
    
    std::cout << "  所有资源已清理完成" << std::endl;
    std::cout << std::endl;
    
    // 7. 示例完成
    std::cout << "=========================================" << std::endl;
    std::cout << "发布订阅模式示例运行完成!" << std::endl;
    std::cout << "=========================================" << std::endl;
    std::cout << std::endl;
    
    std::cout << "示例总结:" << std::endl;
    std::cout << "  场景1 - 负载均衡模式:" << std::endl;
    std::cout << "    - 同一消费者组的多个消费者" << std::endl;
    std::cout << "    - 每条消息只被一个消费者消费" << std::endl;
    std::cout << "    - 适用于高吞吐量、并行处理场景" << std::endl;
    std::cout << std::endl;
    std::cout << "  场景2 - 广播模式:" << std::endl;
    std::cout << "    - 不同消费者组的消费者" << std::endl;
    std::cout << "    - 每条消息被每个消费者组消费一次" << std::endl;
    std::cout << "    - 适用于通知、广播等场景" << std::endl;
    std::cout << std::endl;
    
    return 0;
}
