/**
 * @file full_example.cpp
 * @brief 高性能消息队列系统 - 完整功能示例
 * 
 * 本示例展示了消息队列系统的所有核心功能：
 * 1. 核心消息发布订阅
 * 2. 消息持久化（WAL）
 * 3. 优先级队列
 * 4. 死信队列
 * 5. 消息过滤
 * 6. 权限分级管理
 * 7. 状态监控
 * 8. 日志记录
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
#include <iomanip>

// 包含所有头文件
#include "Broker.h"
#include "Message.h"
#include "Topic.h"
#include "Queue.h"
#include "Producer.h"
#include "Consumer.h"
#include "MessageFilter.h"
#include "User.h"
#include "PermissionManager.h"
#include "Logger.h"
#include "StatusMonitor.h"

// 使用命名空间
using namespace mq;
using namespace mq::auth;
using namespace mq::monitoring;

// 全局统计
std::mutex g_printMutex;

/**
 * @brief 打印分隔线
 */
void printSeparator() {
    std::cout << std::endl;
    std::cout << "============================================================" << std::endl;
    std::cout << std::endl;
}

/**
 * @brief 打印标题
 * @param title 标题
 */
void printTitle(const std::string& title) {
    std::cout << std::endl;
    std::cout << "------------------------------------------------------------" << std::endl;
    std::cout << "  " << title << std::endl;
    std::cout << "------------------------------------------------------------" << std::endl;
    std::cout << std::endl;
}

int main() {
    std::cout << "============================================================" << std::endl;
    std::cout << "    高性能消息队列系统 - 完整功能示例" << std::endl;
    std::cout << "============================================================" << std::endl;
    std::cout << std::endl;
    
    // ========================================================================
    // 1. 系统初始化
    // ========================================================================
    printTitle("1. 系统初始化");
    
    // 1.1 初始化日志系统
    std::cout << "[1.1] 初始化日志系统..." << std::endl;
    LoggerConfig logConfig;
    logConfig.loggerName = "FullDemo";
    logConfig.minLevel = LogLevel::INFO;
    logConfig.enableConsoleOutput = true;
    logConfig.enableFileOutput = true;
    logConfig.logDir = "./logs";
    logConfig.logFileName = "full_demo.log";
    logConfig.enableAsyncLogging = true;
    
    Logger& logger = Logger::getInstance();
    logger.initialize(logConfig);
    
    LOG_INFO("日志系统初始化完成");
    std::cout << "  日志系统已启动" << std::endl;
    std::cout << "  日志级别: INFO" << std::endl;
    std::cout << "  输出目标: 控制台 + 文件" << std::endl;
    
    // 1.2 初始化状态监控
    std::cout << std::endl;
    std::cout << "[1.2] 初始化状态监控..." << std::endl;
    
    StatusMonitor& monitor = StatusMonitor::getInstance();
    monitor.initialize();
    monitor.start();
    
    LOG_INFO("状态监控系统初始化完成");
    std::cout << "  状态监控系统已启动" << std::endl;
    std::cout << "  监控指标: 消息数、延迟、连接数等" << std::endl;
    
    // 1.3 初始化权限管理器
    std::cout << std::endl;
    std::cout << "[1.3] 初始化权限管理器..." << std::endl;
    
    PermissionManager& authManager = PermissionManager::getInstance();
    authManager.initialize();
    
    LOG_INFO("权限管理器初始化完成");
    std::cout << "  权限管理器已启动" << std::endl;
    std::cout << "  默认用户: admin (密码: admin123), guest (密码: guest)" << std::endl;
    
    // 1.4 初始化Broker
    std::cout << std::endl;
    std::cout << "[1.4] 初始化Broker..." << std::endl;
    
    BrokerConfig brokerConfig;
    brokerConfig.brokerId = "full-demo-broker";
    brokerConfig.enablePersistence = false;  // 示例中不启用持久化
    brokerConfig.enableDeadLetterQueue = true;
    brokerConfig.enableAutoCreateTopic = true;
    
    Broker& broker = Broker::getInstance();
    broker.initialize(brokerConfig);
    broker.start();
    
    LOG_INFO("Broker初始化完成");
    std::cout << "  Broker已启动" << std::endl;
    std::cout << "  Broker ID: " << brokerConfig.brokerId << std::endl;
    
    printSeparator();
    
    // ========================================================================
    // 2. 用户认证与权限管理
    // ========================================================================
    printTitle("2. 用户认证与权限管理");
    
    // 2.1 创建测试用户
    std::cout << "[2.1] 创建测试用户..." << std::endl;
    
    // 创建生产者用户
    UserConfig producerUser;
    producerUser.username = "producer_user";
    producerUser.displayName = "消息生产者";
    producerUser.role = UserRole::PRODUCER;
    producerUser.email = "producer@example.com";
    
    if (authManager.createUser(producerUser)) {
        UserPtr user = authManager.getUser("producer_user");
        if (user) {
            user->setPassword("producer123");
            // 限制只能访问特定主题
            user->addAllowedTopic("demo.orders");
            user->addAllowedTopic("demo.notifications");
        }
        std::cout << "  创建用户: producer_user (角色: PRODUCER)" << std::endl;
    }
    
    // 创建消费者用户
    UserConfig consumerUser;
    consumerUser.username = "consumer_user";
    consumerUser.displayName = "消息消费者";
    consumerUser.role = UserRole::CONSUMER;
    consumerUser.email = "consumer@example.com";
    
    if (authManager.createUser(consumerUser)) {
        UserPtr user = authManager.getUser("consumer_user");
        if (user) {
            user->setPassword("consumer123");
            user->addAllowedTopic("demo.orders");
        }
        std::cout << "  创建用户: consumer_user (角色: CONSUMER)" << std::endl;
    }
    
    // 创建操作员用户
    UserConfig operatorUser;
    operatorUser.username = "operator_user";
    operatorUser.displayName = "系统操作员";
    operatorUser.role = UserRole::OPERATOR;
    operatorUser.email = "operator@example.com";
    
    if (authManager.createUser(operatorUser)) {
        UserPtr user = authManager.getUser("operator_user");
        if (user) {
            user->setPassword("operator123");
        }
        std::cout << "  创建用户: operator_user (角色: OPERATOR)" << std::endl;
    }
    
    LOG_INFO("测试用户创建完成");
    
    // 2.2 用户登录认证
    std::cout << std::endl;
    std::cout << "[2.2] 用户登录认证..." << std::endl;
    
    // 管理员登录
    AuthenticationResult adminResult = authManager.login("admin", "admin123", "127.0.0.1", "DemoClient");
    if (adminResult.isSuccess()) {
        std::cout << "  管理员登录成功!" << std::endl;
        std::cout << "    Token: " << adminResult.token.substr(0, 20) << "..." << std::endl;
        std::cout << "    角色: " << User::roleToString(adminResult.role) << std::endl;
        LOG_INFO("管理员登录成功");
    } else {
        std::cout << "  管理员登录失败: " << adminResult.message << std::endl;
    }
    
    // 生产者用户登录
    AuthenticationResult producerResult = authManager.login("producer_user", "producer123");
    if (producerResult.isSuccess()) {
        std::cout << "  生产者用户登录成功!" << std::endl;
        std::cout << "    角色: " << User::roleToString(producerResult.role) << std::endl;
    }
    
    // 2.3 权限检查
    std::cout << std::endl;
    std::cout << "[2.3] 权限检查..." << std::endl;
    
    // 检查管理员权限
    AuthorizationResult adminPerm = authManager.isAdmin(adminResult.token);
    std::cout << "  管理员是否有ADMIN权限: " << (adminPerm.allowed ? "是" : "否") << std::endl;
    
    // 检查生产者是否可以发布消息
    AuthorizationResult publishPerm = authManager.canPublish(producerResult.token, "demo.orders");
    std::cout << "  producer_user是否可以发布到demo.orders: " << (publishPerm.allowed ? "是" : "否") << std::endl;
    
    // 检查消费者是否可以消费消息
    AuthorizationResult consumePerm = authManager.canConsume(producerResult.token, "demo.orders");
    std::cout << "  producer_user是否可以消费demo.orders: " << (consumePerm.allowed ? "是" : "否") << std::endl;
    
    // 2.4 显示所有用户
    std::cout << std::endl;
    std::cout << "[2.4] 当前用户列表..." << std::endl;
    
    std::vector<std::string> users = authManager.getAllUsernames();
    for (const auto& username : users) {
        UserPtr user = authManager.getUser(username);
        if (user) {
            std::cout << "    - " << std::left << std::setw(20) << username 
                      << " (角色: " << std::setw(15) << User::roleToString(user->getRole()) 
                      << ", 激活: " << (user->isActive() ? "是" : "否") << ")" << std::endl;
        }
    }
    
    LOG_INFO("用户认证与权限管理演示完成");
    
    printSeparator();
    
    // ========================================================================
    // 3. 消息发布与订阅
    // ========================================================================
    printTitle("3. 消息发布与订阅");
    
    // 3.1 创建主题
    std::cout << "[3.1] 创建主题..." << std::endl;
    
    std::string ordersTopic = "demo.orders";
    std::string notificationsTopic = "demo.notifications";
    
    TopicConfig ordersConfig;
    ordersConfig.name = ordersTopic;
    ordersConfig.partitionCount = 3;
    ordersConfig.isPersistent = false;
    
    if (broker.createTopic(ordersTopic, ordersConfig)) {
        std::cout << "  创建主题: " << ordersTopic << " (分区数: 3)" << std::endl;
    }
    
    TopicConfig notifConfig;
    notifConfig.name = notificationsTopic;
    notifConfig.partitionCount = 2;
    
    if (broker.createTopic(notificationsTopic, notifConfig)) {
        std::cout << "  创建主题: " << notificationsTopic << " (分区数: 2)" << std::endl;
    }
    
    // 3.2 创建生产者并发布消息
    std::cout << std::endl;
    std::cout << "[3.2] 创建生产者并发布消息..." << std::endl;
    
    ProducerConfig producerConfig;
    producerConfig.clientId = "full-demo-producer";
    producerConfig.deliveryMode = DeliveryMode::AT_LEAST_ONCE;
    producerConfig.maxRetries = 3;
    
    Producer producer(producerConfig);
    producer.initialize();
    
    LOG_INFO("生产者初始化完成，开始发布消息");
    
    const int orderCount = 10;
    std::cout << "  发布 " << orderCount << " 条订单消息..." << std::endl;
    
    for (int i = 0; i < orderCount; ++i) {
        std::string orderId = "ORD-" + std::to_string(1000 + i);
        
        // 根据订单金额设置优先级
        double amount = 100.0 + (i * 50.0);
        MessagePriority priority = (amount > 300.0) ? MessagePriority::HIGH :
                                   (amount > 150.0) ? MessagePriority::NORMAL :
                                   MessagePriority::LOW;
        
        // 创建消息
        MessagePtr message = std::make_shared<Message>();
        message->setTopic(ordersTopic);
        message->setBody("订单 " + orderId + " - 金额: $" + std::to_string(amount));
        message->setPriority(priority);
        message->setProperty("order_id", orderId);
        message->setProperty("amount", std::to_string(amount));
        message->setProperty("type", (i % 2 == 0) ? "重要" : "普通");
        message->setMaxRetryCount(3);
        
        // 发布消息
        auto startTime = std::chrono::steady_clock::now();
        bool success = producer.sendMessage(ordersTopic, message);
        auto endTime = std::chrono::steady_clock::now();
        double latency = std::chrono::duration<double, std::milli>(endTime - startTime).count();
        
        // 记录监控指标
        monitor.recordMessagePublish(ordersTopic, message->getBodySize(), latency);
        
        if (success) {
            std::cout << "    [发布成功] " << orderId 
                      << " (优先级: " << static_cast<int>(priority) 
                      << ", 延迟: " << std::fixed << std::setprecision(2) << latency << "ms)" << std::endl;
        }
        
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    
    // 发布通知消息
    std::cout << std::endl;
    std::cout << "  发布 5 条通知消息..." << std::endl;
    
    for (int i = 0; i < 5; ++i) {
        std::string notification = "系统通知 #" + std::to_string(i + 1);
        producer.send(notificationsTopic, notification, MessagePriority::NORMAL);
        std::cout << "    [发布通知] " << notification << std::endl;
    }
    
    producer.close();
    
    // 3.3 创建消费者并消费消息
    std::cout << std::endl;
    std::cout << "[3.3] 创建消费者并消费消息..." << std::endl;
    
    // 创建带过滤的消费者 - 只消费高优先级和重要订单
    ConsumerConfig consumerConfig;
    consumerConfig.groupId = "full-demo-group";
    consumerConfig.clientId = "full-demo-consumer";
    consumerConfig.autoOffsetReset = OffsetResetStrategy::EARLIEST;
    consumerConfig.enableAutoCommit = false;
    consumerConfig.maxPollRecords = 10;
    
    Consumer consumer(consumerConfig);
    consumer.initialize();
    
    // 创建复合过滤器：优先级>=NORMAL 且 类型=重要
    auto compositeFilter = std::make_shared<CompositeFilter>(FilterLogic::AND);
    
    auto priorityFilter = std::make_shared<PriorityFilter>(MessagePriority::NORMAL, MessagePriority::HIGHEST);
    auto typeFilter = std::make_shared<PropertyFilter>("type", FilterOperator::EQUALS, "重要");
    
    compositeFilter->addFilter(priorityFilter);
    compositeFilter->addFilter(typeFilter);
    
    consumer.setFilter(compositeFilter);
    consumer.subscribe(ordersTopic);
    
    LOG_INFO("消费者初始化完成，开始消费消息");
    std::cout << "  消费者配置:" << std::endl;
    std::cout << "    - 组ID: " << consumerConfig.groupId << std::endl;
    std::cout << "    - 过滤器: (优先级 >= NORMAL) AND (类型 = 重要)" << std::endl;
    std::cout << std::endl;
    std::cout << "  开始消费消息..." << std::endl;
    
    int consumedCount = 0;
    int emptyPolls = 0;
    
    while (emptyPolls < 10) {
        std::vector<ConsumerRecord> records = consumer.poll(100);
        
        if (records.empty()) {
            emptyPolls++;
            continue;
        }
        
        emptyPolls = 0;
        
        for (const auto& record : records) {
            consumedCount++;
            
            auto startTime = std::chrono::steady_clock::now();
            
            // 模拟处理
            std::this_thread::sleep_for(std::chrono::milliseconds(30));
            
            auto endTime = std::chrono::steady_clock::now();
            double latency = std::chrono::duration<double, std::milli>(endTime - startTime).count();
            
            // 记录监控指标
            monitor.recordMessageConsume(ordersTopic, record.value.size(), latency);
            
            // 手动确认
            consumer.commitSync();
            
            std::cout << "    [消费成功] " << record.value 
                      << " (处理延迟: " << std::fixed << std::setprecision(2) << latency << "ms)" << std::endl;
        }
    }
    
    consumer.close();
    
    std::cout << std::endl;
    std::cout << "  消费完成! 共消费 " << consumedCount << " 条消息" << std::endl;
    
    LOG_INFO("消息发布与订阅演示完成");
    
    printSeparator();
    
    // ========================================================================
    // 4. 系统状态监控
    // ========================================================================
    printTitle("4. 系统状态监控");
    
    // 4.1 显示系统状态
    std::cout << "[4.1] 系统状态..." << std::endl;
    
    SystemStats stats = monitor.getSystemStats();
    
    std::cout << "  系统状态: " << StatusMonitor::statusToString(stats.status) << std::endl;
    std::cout << "  运行时间: " << (stats.uptime / 1000) << " 秒" << std::endl;
    std::cout << std::endl;
    
    // 4.2 显示消息统计
    std::cout << "[4.2] 消息统计..." << std::endl;
    
    std::cout << "  总发布消息数: " << stats.totalPublished << std::endl;
    std::cout << "  总消费消息数: " << stats.totalConsumed << std::endl;
    std::cout << "  死信消息数: " << stats.totalDeadLetters << std::endl;
    std::cout << std::endl;
    
    // 4.3 显示性能指标
    std::cout << "[4.3] 性能指标..." << std::endl;
    
    auto publishMetric = monitor.getMetric("latency.publish");
    auto consumeMetric = monitor.getMetric("latency.consume");
    
    if (publishMetric && publishMetric->count > 0) {
        double avgPublish = publishMetric->sumValue / publishMetric->count;
        std::cout << "  平均发布延迟: " << std::fixed << std::setprecision(2) << avgPublish << " ms" << std::endl;
        std::cout << "  最小发布延迟: " << std::fixed << std::setprecision(2) << publishMetric->minValue << " ms" << std::endl;
        std::cout << "  最大发布延迟: " << std::fixed << std::setprecision(2) << publishMetric->maxValue << " ms" << std::endl;
    }
    
    if (consumeMetric && consumeMetric->count > 0) {
        double avgConsume = consumeMetric->sumValue / consumeMetric->count;
        std::cout << "  平均消费延迟: " << std::fixed << std::setprecision(2) << avgConsume << " ms" << std::endl;
    }
    
    // 4.4 显示Broker统计
    std::cout << std::endl;
    std::cout << "[4.4] Broker统计..." << std::endl;
    
    std::cout << "  主题数量: " << broker.getTopicCount() << std::endl;
    std::cout << "  队列数量: " << broker.getQueueCount() << std::endl;
    std::cout << "  总入队消息数: " << broker.getTotalEnqueueCount() << std::endl;
    std::cout << "  总出队消息数: " << broker.getTotalDequeueCount() << std::endl;
    
    // 4.5 显示活跃会话
    std::cout << std::endl;
    std::cout << "[4.5] 活跃会话..." << std::endl;
    
    std::cout << "  活跃会话数: " << authManager.getActiveSessionCount() << std::endl;
    
    LOG_INFO("系统状态监控演示完成");
    
    printSeparator();
    
    // ========================================================================
    // 5. 系统清理
    // ========================================================================
    printTitle("5. 系统清理");
    
    std::cout << "[5.1] 停止所有组件..." << std::endl;
    
    // 停止监控
    monitor.stop();
    std::cout << "  状态监控已停止" << std::endl;
    
    // 停止Broker
    broker.stop();
    std::cout << "  Broker已停止" << std::endl;
    
    // 停止权限管理器
    authManager.shutdown();
    std::cout << "  权限管理器已停止" << std::endl;
    
    // 停止日志系统
    logger.shutdown();
    std::cout << "  日志系统已停止" << std::endl;
    
    printSeparator();
    
    // ========================================================================
    // 6. 示例总结
    // ========================================================================
    std::cout << "============================================================" << std::endl;
    std::cout << "    完整功能示例运行完成!" << std::endl;
    std::cout << "============================================================" << std::endl;
    std::cout << std::endl;
    
    std::cout << "功能演示总结:" << std::endl;
    std::cout << std::endl;
    
    std::cout << "  1. 日志系统" << std::endl;
    std::cout << "     - 支持控制台和文件输出" << std::endl;
    std::cout << "     - 支持异步日志记录" << std::endl;
    std::cout << "     - 支持日志级别控制" << std::endl;
    std::cout << std::endl;
    
    std::cout << "  2. 权限管理" << std::endl;
    std::cout << "     - 多角色系统 (GUEST, VIEWER, CONSUMER, PRODUCER, OPERATOR, ADMIN, SUPER_ADMIN)" << std::endl;
    std::cout << "     - 用户认证和Token管理" << std::endl;
    std::cout << "     - 细粒度权限检查" << std::endl;
    std::cout << "     - 主题访问控制" << std::endl;
    std::cout << std::endl;
    
    std::cout << "  3. 消息发布订阅" << std::endl;
    std::cout << "     - 多分区主题" << std::endl;
    std::cout << "     - 消息优先级" << std::endl;
    std::cout << "     - 消息属性" << std::endl;
    std::cout << "     - 发布确认" << std::endl;
    std::cout << std::endl;
    
    std::cout << "  4. 消息过滤" << std::endl;
    std::cout << "     - 基于优先级过滤" << std::endl;
    std::cout << "     - 基于属性过滤" << std::endl;
    std::cout << "     - 复合过滤 (AND/OR)" << std::endl;
    std::cout << std::endl;
    
    std::cout << "  5. 状态监控" << std::endl;
    std::cout << "     - 系统状态监控" << std::endl;
    std::cout << "     - 性能指标收集" << std::endl;
    std::cout << "     - 延迟统计" << std::endl;
    std::cout << std::endl;
    
    return 0;
}
