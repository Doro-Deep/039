/**
 * @file basic_example.cpp
 * @brief 高性能消息队列系统 - 基础示例
 * 
 * 本示例展示了消息队列系统的基本使用方法：
 * 1. 初始化Broker
 * 2. 创建主题
 * 3. 发布消息
 * 4. 消费消息
 * 5. 确认消息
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

// 包含核心头文件
#include "Broker.h"
#include "Message.h"
#include "Producer.h"
#include "Consumer.h"
#include "Logger.h"

// 使用命名空间
using namespace mq;
using namespace mq::monitoring;

int main() {
    std::cout << "=========================================" << std::endl;
    std::cout << "高性能消息队列系统 - 基础示例" << std::endl;
    std::cout << "=========================================" << std::endl;
    std::cout << std::endl;
    
    // 1. 初始化日志系统
    std::cout << "[步骤 1] 初始化日志系统..." << std::endl;
    LoggerConfig logConfig;
    logConfig.minLevel = LogLevel::INFO;
    logConfig.enableConsoleOutput = true;
    logConfig.enableFileOutput = false;  // 示例中不输出到文件
    Logger::getInstance().initialize(logConfig);
    
    LOG_INFO("日志系统初始化完成");
    std::cout << "  日志系统已初始化，级别: INFO" << std::endl;
    std::cout << std::endl;
    
    // 2. 初始化Broker
    std::cout << "[步骤 2] 初始化Broker..." << std::endl;
    BrokerConfig brokerConfig;
    brokerConfig.brokerId = "demo-broker-001";
    brokerConfig.enablePersistence = false;  // 示例中不启用持久化
    brokerConfig.enableDeadLetterQueue = true;
    
    Broker& broker = Broker::getInstance();
    if (!broker.initialize(brokerConfig)) {
        std::cerr << "  错误: Broker初始化失败!" << std::endl;
        return 1;
    }
    
    // 启动Broker
    broker.start();
    LOG_INFO("Broker启动完成");
    std::cout << "  Broker已启动，ID: " << brokerConfig.brokerId << std::endl;
    std::cout << std::endl;
    
    // 3. 创建主题
    std::cout << "[步骤 3] 创建主题..." << std::endl;
    std::string topicName = "demo.topic.orders";
    
    TopicConfig topicConfig;
    topicConfig.name = topicName;
    topicConfig.partitionCount = 2;
    topicConfig.isPersistent = false;
    
    if (broker.createTopic(topicName, topicConfig)) {
        LOG_INFO("主题创建成功: " + topicName);
        std::cout << "  主题创建成功: " << topicName << std::endl;
        std::cout << "    分区数: " << topicConfig.partitionCount << std::endl;
    } else {
        std::cerr << "  警告: 主题创建可能已存在" << std::endl;
    }
    std::cout << std::endl;
    
    // 4. 创建生产者并发布消息
    std::cout << "[步骤 4] 创建生产者并发布消息..." << std::endl;
    
    ProducerConfig producerConfig;
    producerConfig.clientId = "demo-producer-001";
    producerConfig.deliveryMode = DeliveryMode::AT_LEAST_ONCE;
    producerConfig.maxRetries = 3;
    
    Producer producer(producerConfig);
    if (!producer.initialize()) {
        std::cerr << "  错误: 生产者初始化失败!" << std::endl;
        return 1;
    }
    
    LOG_INFO("生产者初始化完成，开始发布消息...");
    
    // 发布10条消息
    const int messageCount = 10;
    for (int i = 0; i < messageCount; ++i) {
        std::string messageBody = "订单消息 #" + std::to_string(i + 1) + 
                                   " - 订单ID: ORDER-" + std::to_string(1000 + i);
        
        // 设置消息优先级（交替使用不同优先级）
        MessagePriority priority = (i % 3 == 0) ? MessagePriority::HIGH :
                                   (i % 3 == 1) ? MessagePriority::NORMAL :
                                   MessagePriority::LOW;
        
        // 发布消息
        if (producer.send(topicName, messageBody, priority)) {
            std::cout << "  [发布成功] 消息 #" << (i + 1) << 
                         " (优先级: " << static_cast<int>(priority) << ")" << std::endl;
            LOG_INFO("消息发布成功: " + messageBody);
        } else {
            std::cerr << "  [发布失败] 消息 #" << (i + 1) << std::endl;
            LOG_ERROR("消息发布失败: #" + std::to_string(i + 1));
        }
        
        // 模拟一点延迟
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
    
    std::cout << std::endl;
    std::cout << "  已发布消息数: " << producer.getSentCount() << std::endl;
    std::cout << "  失败消息数: " << producer.getFailedCount() << std::endl;
    std::cout << std::endl;
    
    // 5. 创建消费者并消费消息
    std::cout << "[步骤 5] 创建消费者并消费消息..." << std::endl;
    
    ConsumerConfig consumerConfig;
    consumerConfig.groupId = "demo-consumer-group";
    consumerConfig.clientId = "demo-consumer-001";
    consumerConfig.autoOffsetReset = OffsetResetStrategy::EARLIEST;
    consumerConfig.enableAutoCommit = true;
    consumerConfig.maxPollRecords = 5;
    
    Consumer consumer(consumerConfig);
    if (!consumer.initialize()) {
        std::cerr << "  错误: 消费者初始化失败!" << std::endl;
        return 1;
    }
    
    // 订阅主题
    consumer.subscribe(topicName);
    LOG_INFO("消费者订阅主题: " + topicName);
    std::cout << "  消费者已订阅主题: " << topicName << std::endl;
    std::cout << std::endl;
    
    // 消费消息
    int consumedCount = 0;
    int emptyPolls = 0;
    const int maxEmptyPolls = 5;  // 连续5次空轮询后停止
    
    std::cout << "  开始消费消息..." << std::endl;
    std::cout << "  ------------------------" << std::endl;
    
    while (emptyPolls < maxEmptyPolls) {
        // 轮询消息，超时时间100ms
        std::vector<ConsumerRecord> records = consumer.poll(100);
        
        if (records.empty()) {
            emptyPolls++;
            continue;
        }
        
        emptyPolls = 0;  // 重置空轮询计数
        
        // 处理消息
        for (const auto& record : records) {
            consumedCount++;
            
            std::cout << "  [消费成功] 消息 #" << consumedCount << std::endl;
            std::cout << "    主题: " << record.topic << std::endl;
            std::cout << "    内容: " << record.value << std::endl;
            std::cout << "    时间戳: " << record.timestamp << std::endl;
            
            LOG_INFO("消息消费成功: " + record.value);
            
            // 模拟处理时间
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
        
        std::cout << std::endl;
    }
    
    std::cout << "  ------------------------" << std::endl;
    std::cout << "  消费完成!" << std::endl;
    std::cout << "  已消费消息数: " << consumedCount << std::endl;
    std::cout << std::endl;
    
    // 6. 显示Broker统计信息
    std::cout << "[步骤 6] Broker统计信息..." << std::endl;
    std::cout << "  主题数量: " << broker.getTopicCount() << std::endl;
    std::cout << "  队列数量: " << broker.getQueueCount() << std::endl;
    std::cout << "  总入队消息数: " << broker.getTotalEnqueueCount() << std::endl;
    std::cout << "  总出队消息数: " << broker.getTotalDequeueCount() << std::endl;
    std::cout << std::endl;
    
    // 7. 清理资源
    std::cout << "[步骤 7] 清理资源..." << std::endl;
    
    // 关闭消费者
    consumer.close();
    LOG_INFO("消费者已关闭");
    
    // 关闭生产者
    producer.close();
    LOG_INFO("生产者已关闭");
    
    // 停止Broker
    broker.stop();
    LOG_INFO("Broker已停止");
    
    // 关闭日志系统
    Logger::getInstance().shutdown();
    
    std::cout << "  所有资源已清理完成" << std::endl;
    std::cout << std::endl;
    
    // 8. 示例完成
    std::cout << "=========================================" << std::endl;
    std::cout << "基础示例运行完成!" << std::endl;
    std::cout << "=========================================" << std::endl;
    std::cout << std::endl;
    
    std::cout << "示例总结:" << std::endl;
    std::cout << "  - 成功初始化Broker、生产者、消费者" << std::endl;
    std::cout << "  - 发布了 " << messageCount << " 条消息" << std::endl;
    std::cout << "  - 消费了 " << consumedCount << " 条消息" << std::endl;
    std::cout << "  - 演示了消息优先级、发布确认、自动提交等功能" << std::endl;
    std::cout << std::endl;
    
    return 0;
}
