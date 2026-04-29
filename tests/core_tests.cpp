/**
 * @file core_tests.cpp
 * @brief 高性能消息队列系统 - 核心功能测试
 * 
 * 本文件包含消息队列系统的核心功能测试：
 * 1. Message类测试
 * 2. Broker类测试
 * 3. 生产者和消费者测试
 * 4. 消息过滤测试
 * 5. 权限管理测试
 * 
 * @author High Performance MQ Team
 * @version 1.0
 * @date 2026-04-29
 */

#include <iostream>
#include <string>
#include <memory>
#include <cassert>
#include <chrono>
#include <thread>
#include <vector>

// 包含核心头文件
#include "Message.h"
#include "Broker.h"
#include "Producer.h"
#include "Consumer.h"
#include "MessageFilter.h"
#include "User.h"
#include "PermissionManager.h"
#include "Logger.h"

// 使用命名空间
using namespace mq;
using namespace mq::auth;
using namespace mq::monitoring;

// 测试统计
int g_passedTests = 0;
int g_failedTests = 0;

// 测试宏
#define TEST_CASE(name) \
    std::cout << "[测试] " << name << " ... ";

#define TEST_PASS() \
    do { \
        std::cout << "通过" << std::endl; \
        g_passedTests++; \
    } while(0)

#define TEST_FAIL(msg) \
    do { \
        std::cout << "失败: " << msg << std::endl; \
        g_failedTests++; \
    } while(0)

#define TEST_ASSERT(condition, msg) \
    do { \
        if (!(condition)) { \
            TEST_FAIL(msg); \
            return; \
        } \
    } while(0)

// ========================================================================
// Message类测试
// ========================================================================
void test_Message_basic() {
    TEST_CASE("Message - 基本功能");
    
    // 测试默认构造函数
    Message msg1;
    TEST_ASSERT(!msg1.getMessageId().empty(), "消息ID不应为空");
    
    // 测试带参数构造函数
    Message msg2("test.topic", "Hello World", MessagePriority::HIGH);
    TEST_ASSERT(msg2.getTopic() == "test.topic", "主题不正确");
    TEST_ASSERT(msg2.getBody() == "Hello World", "消息体不正确");
    TEST_ASSERT(msg2.getPriority() == MessagePriority::HIGH, "优先级不正确");
    
    // 测试状态
    TEST_ASSERT(msg2.getStatus() == MessageStatus::PENDING, "初始状态应为PENDING");
    
    TEST_PASS();
}

void test_Message_serialization() {
    TEST_CASE("Message - 序列化和反序列化");
    
    Message original;
    original.setTopic("test.topic");
    original.setBody("Test message body");
    original.setPriority(MessagePriority::HIGH);
    original.setProperty("key1", "value1");
    original.setProperty("key2", "value2");
    original.setTTL(60000);  // 60秒过期
    
    // 序列化
    std::string serialized = original.serialize();
    TEST_ASSERT(!serialized.empty(), "序列化结果不应为空");
    
    // 反序列化
    Message deserialized = Message::deserialize(serialized);
    
    // 验证字段
    TEST_ASSERT(deserialized.getTopic() == original.getTopic(), "主题不匹配");
    TEST_ASSERT(deserialized.getBody() == original.getBody(), "消息体不匹配");
    TEST_ASSERT(deserialized.getPriority() == original.getPriority(), "优先级不匹配");
    TEST_ASSERT(deserialized.getProperty("key1") == "value1", "属性key1不匹配");
    TEST_ASSERT(deserialized.getProperty("key2") == "value2", "属性key2不匹配");
    
    TEST_PASS();
}

void test_Message_retry() {
    TEST_CASE("Message - 重试机制");
    
    Message msg;
    msg.setMaxRetryCount(3);
    
    TEST_ASSERT(msg.getRetryCount() == 0, "初始重试次数应为0");
    TEST_ASSERT(msg.canRetry() == true, "初始应可以重试");
    
    // 第一次重试
    bool canRetry = msg.incrementRetryCount();
    TEST_ASSERT(msg.getRetryCount() == 1, "重试次数应为1");
    TEST_ASSERT(canRetry == true, "仍应可以重试");
    
    // 第二次重试
    canRetry = msg.incrementRetryCount();
    TEST_ASSERT(msg.getRetryCount() == 2, "重试次数应为2");
    TEST_ASSERT(canRetry == true, "仍应可以重试");
    
    // 第三次重试
    canRetry = msg.incrementRetryCount();
    TEST_ASSERT(msg.getRetryCount() == 3, "重试次数应为3");
    TEST_ASSERT(canRetry == false, "不应再可以重试");
    TEST_ASSERT(msg.canRetry() == false, "canRetry应返回false");
    
    TEST_PASS();
}

void test_Message_expiration() {
    TEST_CASE("Message - 过期机制");
    
    Message msg;
    
    // 初始状态不应过期
    TEST_ASSERT(msg.isExpired() == false, "初始消息不应过期");
    
    // 设置TTL为100毫秒
    msg.setTTL(100);
    TEST_ASSERT(msg.isExpired() == false, "刚设置TTL后不应过期");
    
    // 等待150毫秒
    std::this_thread::sleep_for(std::chrono::milliseconds(150));
    
    TEST_ASSERT(msg.isExpired() == true, "等待后应过期");
    
    TEST_PASS();
}

void test_Message_priority() {
    TEST_CASE("Message - 优先级比较");
    
    Message lowMsg;
    lowMsg.setPriority(MessagePriority::LOW);
    
    Message normalMsg;
    normalMsg.setPriority(MessagePriority::NORMAL);
    
    Message highMsg;
    highMsg.setPriority(MessagePriority::HIGH);
    
    Message highestMsg;
    highestMsg.setPriority(MessagePriority::HIGHEST);
    
    // 测试比较运算符
    TEST_ASSERT(lowMsg < normalMsg, "LOW优先级应小于NORMAL");
    TEST_ASSERT(normalMsg < highMsg, "NORMAL优先级应小于HIGH");
    TEST_ASSERT(highMsg < highestMsg, "HIGH优先级应小于HIGHEST");
    
    TEST_ASSERT(highestMsg > highMsg, "HIGHEST优先级应大于HIGH");
    TEST_ASSERT(highMsg > normalMsg, "HIGH优先级应大于NORMAL");
    
    TEST_PASS();
}

// ========================================================================
// Broker类测试
// ========================================================================
void test_Broker_initialization() {
    TEST_CASE("Broker - 初始化");
    
    Broker& broker = Broker::getInstance();
    
    TEST_ASSERT(broker.isInitialized() == false, "初始状态不应初始化");
    
    BrokerConfig config;
    bool success = broker.initialize(config);
    
    TEST_ASSERT(success == true, "初始化应成功");
    TEST_ASSERT(broker.isInitialized() == true, "isInitialized应返回true");
    
    TEST_PASS();
}

void test_Broker_topic_management() {
    TEST_CASE("Broker - 主题管理");
    
    Broker& broker = Broker::getInstance();
    if (!broker.isInitialized()) {
        broker.initialize();
    }
    
    std::string topicName = "test.topic.management";
    
    // 测试创建主题
    bool created = broker.createTopic(topicName);
    TEST_ASSERT(created == true, "创建主题应成功");
    
    // 测试主题是否存在
    TEST_ASSERT(broker.hasTopic(topicName) == true, "hasTopic应返回true");
    
    // 测试获取主题
    TopicPtr topic = broker.getTopic(topicName);
    TEST_ASSERT(topic != nullptr, "getTopic应返回非空指针");
    TEST_ASSERT(topic->getName() == topicName, "主题名称不匹配");
    
    // 测试获取主题名称列表
    std::vector<std::string> topicNames = broker.getTopicNames();
    bool found = false;
    for (const auto& name : topicNames) {
        if (name == topicName) {
            found = true;
            break;
        }
    }
    TEST_ASSERT(found == true, "主题名称应在列表中");
    
    // 测试删除主题
    bool deleted = broker.deleteTopic(topicName);
    TEST_ASSERT(deleted == true, "删除主题应成功");
    TEST_ASSERT(broker.hasTopic(topicName) == false, "删除后主题不应存在");
    
    TEST_PASS();
}

void test_Broker_message_flow() {
    TEST_CASE("Broker - 消息流");
    
    Broker& broker = Broker::getInstance();
    if (!broker.isRunning()) {
        if (!broker.isInitialized()) {
            broker.initialize();
        }
        broker.start();
    }
    
    std::string topicName = "test.topic.flow";
    broker.createTopic(topicName);
    
    // 测试发布消息
    bool published = broker.publish(topicName, "Test message 1");
    TEST_ASSERT(published == true, "发布消息应成功");
    
    published = broker.publish(topicName, "Test message 2");
    TEST_ASSERT(published == true, "发布第二条消息应成功");
    
    // 测试消费消息
    MessagePtr msg1 = broker.consume(topicName);
    TEST_ASSERT(msg1 != nullptr, "消费消息应成功");
    TEST_ASSERT(!msg1->getBody().empty(), "消息体不应为空");
    
    MessagePtr msg2 = broker.consume(topicName);
    TEST_ASSERT(msg2 != nullptr, "消费第二条消息应成功");
    
    // 测试确认消息
    bool acked = broker.acknowledge(msg1->getMessageId(), topicName);
    TEST_ASSERT(acked == true, "确认消息应成功");
    
    TEST_PASS();
}

// ========================================================================
// 生产者和消费者测试
// ========================================================================
void test_Producer_basic() {
    TEST_CASE("Producer - 基本功能");
    
    // 确保Broker已启动
    Broker& broker = Broker::getInstance();
    if (!broker.isRunning()) {
        if (!broker.isInitialized()) {
            broker.initialize();
        }
        broker.start();
    }
    
    std::string topicName = "test.producer.basic";
    
    ProducerConfig config;
    config.clientId = "test-producer";
    
    Producer producer(config);
    TEST_ASSERT(producer.isInitialized() == false, "初始状态不应初始化");
    
    bool initialized = producer.initialize();
    TEST_ASSERT(initialized == true, "初始化应成功");
    TEST_ASSERT(producer.isInitialized() == true, "isInitialized应返回true");
    
    // 测试发送消息
    bool sent = producer.send(topicName, "Test message from producer");
    TEST_ASSERT(sent == true, "发送消息应成功");
    
    TEST_ASSERT(producer.getSentCount() == 1, "发送计数应为1");
    TEST_ASSERT(producer.getFailedCount() == 0, "失败计数应为0");
    
    producer.close();
    
    TEST_PASS();
}

void test_Consumer_basic() {
    TEST_CASE("Consumer - 基本功能");
    
    // 确保Broker已启动
    Broker& broker = Broker::getInstance();
    if (!broker.isRunning()) {
        if (!broker.isInitialized()) {
            broker.initialize();
        }
        broker.start();
    }
    
    std::string topicName = "test.consumer.basic";
    broker.createTopic(topicName);
    
    // 先发布一些消息
    Producer producer;
    producer.initialize();
    producer.send(topicName, "Message 1");
    producer.send(topicName, "Message 2");
    producer.send(topicName, "Message 3");
    producer.close();
    
    // 创建消费者
    ConsumerConfig config;
    config.groupId = "test-group";
    config.clientId = "test-consumer";
    config.autoOffsetReset = OffsetResetStrategy::EARLIEST;
    
    Consumer consumer(config);
    consumer.initialize();
    consumer.subscribe(topicName);
    
    // 测试轮询消息
    std::vector<ConsumerRecord> records = consumer.poll(500);
    TEST_ASSERT(!records.empty(), "轮询应返回消息");
    
    int consumed = 0;
    while (true) {
        std::vector<ConsumerRecord> moreRecords = consumer.poll(200);
        if (moreRecords.empty()) {
            break;
        }
        consumed += moreRecords.size();
    }
    
    TEST_ASSERT(consumed + records.size() >= 3, "至少应消费3条消息");
    
    consumer.close();
    
    TEST_PASS();
}

// ========================================================================
// 消息过滤测试
// ========================================================================
void test_MessageFilter_priority() {
    TEST_CASE("MessageFilter - 优先级过滤");
    
    // 创建高优先级过滤器
    auto highFilter = std::make_shared<PriorityFilter>(MessagePriority::HIGH, MessagePriority::HIGHEST);
    
    // 创建测试消息
    MessagePtr lowMsg = std::make_shared<Message>();
    lowMsg->setPriority(MessagePriority::LOW);
    
    MessagePtr normalMsg = std::make_shared<Message>();
    normalMsg->setPriority(MessagePriority::NORMAL);
    
    MessagePtr highMsg = std::make_shared<Message>();
    highMsg->setPriority(MessagePriority::HIGH);
    
    MessagePtr highestMsg = std::make_shared<Message>();
    highestMsg->setPriority(MessagePriority::HIGHEST);
    
    // 测试过滤
    TEST_ASSERT(highFilter->matches(lowMsg) == false, "LOW优先级应被过滤");
    TEST_ASSERT(highFilter->matches(normalMsg) == false, "NORMAL优先级应被过滤");
    TEST_ASSERT(highFilter->matches(highMsg) == true, "HIGH优先级应通过");
    TEST_ASSERT(highFilter->matches(highestMsg) == true, "HIGHEST优先级应通过");
    
    // 测试单优先级过滤器
    auto normalFilter = std::make_shared<PriorityFilter>(MessagePriority::NORMAL);
    TEST_ASSERT(normalFilter->matches(normalMsg) == true, "NORMAL应通过单优先级过滤器");
    TEST_ASSERT(normalFilter->matches(highMsg) == false, "HIGH不应通过单优先级过滤器");
    
    TEST_PASS();
}

void test_MessageFilter_property() {
    TEST_CASE("MessageFilter - 属性过滤");
    
    // 创建等于过滤器
    auto equalsFilter = std::make_shared<PropertyFilter>("type", FilterOperator::EQUALS, "important");
    
    // 创建包含过滤器
    auto containsFilter = std::make_shared<PropertyFilter>("content", FilterOperator::CONTAINS, "test");
    
    // 创建测试消息
    MessagePtr msg1 = std::make_shared<Message>();
    msg1->setProperty("type", "important");
    msg1->setProperty("content", "this is a test message");
    
    MessagePtr msg2 = std::make_shared<Message>();
    msg2->setProperty("type", "normal");
    msg2->setProperty("content", "just a message");
    
    // 测试等于过滤器
    TEST_ASSERT(equalsFilter->matches(msg1) == true, "type=important应通过等于过滤器");
    TEST_ASSERT(equalsFilter->matches(msg2) == false, "type=normal不应通过等于过滤器");
    
    // 测试包含过滤器
    TEST_ASSERT(containsFilter->matches(msg1) == true, "包含'test'应通过包含过滤器");
    TEST_ASSERT(containsFilter->matches(msg2) == false, "不包含'test'不应通过包含过滤器");
    
    TEST_PASS();
}

void test_MessageFilter_composite() {
    TEST_CASE("MessageFilter - 复合过滤");
    
    // 创建AND复合过滤器
    auto andFilter = std::make_shared<CompositeFilter>(FilterLogic::AND);
    
    // 添加条件：优先级>=NORMAL 且 type=important
    auto priorityFilter = std::make_shared<PriorityFilter>(MessagePriority::NORMAL, MessagePriority::HIGHEST);
    auto propertyFilter = std::make_shared<PropertyFilter>("type", FilterOperator::EQUALS, "important");
    
    andFilter->addFilter(priorityFilter);
    andFilter->addFilter(propertyFilter);
    
    // 创建测试消息
    MessagePtr msg1 = std::make_shared<Message>();
    msg1->setPriority(MessagePriority::HIGH);
    msg1->setProperty("type", "important");
    
    MessagePtr msg2 = std::make_shared<Message>();
    msg2->setPriority(MessagePriority::HIGH);
    msg2->setProperty("type", "normal");
    
    MessagePtr msg3 = std::make_shared<Message>();
    msg3->setPriority(MessagePriority::LOW);
    msg3->setProperty("type", "important");
    
    // 测试AND过滤
    TEST_ASSERT(andFilter->matches(msg1) == true, "HIGH+important应通过AND过滤器");
    TEST_ASSERT(andFilter->matches(msg2) == false, "HIGH+normal不应通过AND过滤器");
    TEST_ASSERT(andFilter->matches(msg3) == false, "LOW+important不应通过AND过滤器");
    
    // 创建OR复合过滤器
    auto orFilter = std::make_shared<CompositeFilter>(FilterLogic::OR);
    orFilter->addFilter(priorityFilter);
    orFilter->addFilter(propertyFilter);
    
    // 测试OR过滤
    TEST_ASSERT(orFilter->matches(msg1) == true, "HIGH+important应通过OR过滤器");
    TEST_ASSERT(orFilter->matches(msg2) == true, "HIGH+normal应通过OR过滤器（满足优先级条件）");
    TEST_ASSERT(orFilter->matches(msg3) == true, "LOW+important应通过OR过滤器（满足类型条件）");
    
    TEST_PASS();
}

// ========================================================================
// 权限管理测试
// ========================================================================
void test_User_basic() {
    TEST_CASE("User - 基本功能");
    
    UserConfig config;
    config.username = "testuser";
    config.displayName = "Test User";
    config.email = "test@example.com";
    config.role = UserRole::PRODUCER;
    config.isActive = true;
    
    User user(config);
    user.setPassword("testpass123");
    
    TEST_ASSERT(user.getUsername() == "testuser", "用户名不匹配");
    TEST_ASSERT(user.getDisplayName() == "Test User", "显示名称不匹配");
    TEST_ASSERT(user.getEmail() == "test@example.com", "邮箱不匹配");
    TEST_ASSERT(user.getRole() == UserRole::PRODUCER, "角色不匹配");
    TEST_ASSERT(user.isActive() == true, "应处于激活状态");
    
    // 测试密码验证
    TEST_ASSERT(user.verifyPassword("testpass123") == true, "密码验证应成功");
    TEST_ASSERT(user.verifyPassword("wrongpassword") == false, "错误密码验证应失败");
    
    TEST_PASS();
}

void test_User_permissions() {
    TEST_CASE("User - 权限检查");
    
    // 测试不同角色的权限
    User guest("guest", UserRole::GUEST);
    User consumer("consumer", UserRole::CONSUMER);
    User producer("producer", UserRole::PRODUCER);
    User admin("admin", UserRole::ADMIN);
    User superAdmin("superadmin", UserRole::SUPER_ADMIN);
    
    // 测试发布权限
    TEST_ASSERT(guest.hasPermission(Permission::MESSAGE_PUBLISH) == false, "GUEST不应有发布权限");
    TEST_ASSERT(consumer.hasPermission(Permission::MESSAGE_PUBLISH) == false, "CONSUMER不应有发布权限");
    TEST_ASSERT(producer.hasPermission(Permission::MESSAGE_PUBLISH) == true, "PRODUCER应有发布权限");
    TEST_ASSERT(admin.hasPermission(Permission::MESSAGE_PUBLISH) == true, "ADMIN应有发布权限");
    TEST_ASSERT(superAdmin.hasPermission(Permission::MESSAGE_PUBLISH) == true, "SUPER_ADMIN应有发布权限");
    
    // 测试消费权限
    TEST_ASSERT(guest.hasPermission(Permission::MESSAGE_CONSUME) == false, "GUEST不应有消费权限");
    TEST_ASSERT(consumer.hasPermission(Permission::MESSAGE_CONSUME) == true, "CONSUMER应有消费权限");
    TEST_ASSERT(producer.hasPermission(Permission::MESSAGE_CONSUME) == false, "PRODUCER不应有消费权限");
    TEST_ASSERT(admin.hasPermission(Permission::MESSAGE_CONSUME) == true, "ADMIN应有消费权限");
    
    // 测试用户管理权限
    TEST_ASSERT(admin.hasPermission(Permission::USER_CREATE) == true, "ADMIN应有用户创建权限");
    TEST_ASSERT(producer.hasPermission(Permission::USER_CREATE) == false, "PRODUCER不应有用户创建权限");
    
    // 测试系统管理权限
    TEST_ASSERT(superAdmin.hasPermission(Permission::SYSTEM_SHUTDOWN) == true, "SUPER_ADMIN应有系统关闭权限");
    TEST_ASSERT(admin.hasPermission(Permission::SYSTEM_SHUTDOWN) == false, "ADMIN不应有系统关闭权限");
    
    TEST_PASS();
}

void test_PermissionManager_authentication() {
    TEST_CASE("PermissionManager - 认证");
    
    PermissionManager& authManager = PermissionManager::getInstance();
    authManager.initialize();
    
    // 测试默认管理员登录
    AuthenticationResult result = authManager.login("admin", "admin123");
    TEST_ASSERT(result.isSuccess() == true, "管理员登录应成功");
    TEST_ASSERT(result.role == UserRole::SUPER_ADMIN, "角色应为SUPER_ADMIN");
    TEST_ASSERT(!result.token.empty(), "Token不应为空");
    
    // 测试错误密码
    AuthenticationResult badResult = authManager.login("admin", "wrongpassword");
    TEST_ASSERT(badResult.isSuccess() == false, "错误密码登录应失败");
    TEST_ASSERT(badResult.status == AuthStatus::INVALID_CREDENTIALS, "状态应为INVALID_CREDENTIALS");
    
    // 测试不存在的用户
    AuthenticationResult noUserResult = authManager.login("nonexistent", "password");
    TEST_ASSERT(noUserResult.isSuccess() == false, "不存在的用户登录应失败");
    TEST_ASSERT(noUserResult.status == AuthStatus::USER_NOT_FOUND, "状态应为USER_NOT_FOUND");
    
    // 测试Token验证
    AuthenticationResult validateResult = authManager.validateToken(result.token);
    TEST_ASSERT(validateResult.isSuccess() == true, "Token验证应成功");
    
    // 测试登出
    bool logoutSuccess = authManager.logout(result.token);
    TEST_ASSERT(logoutSuccess == true, "登出应成功");
    
    // 登出后Token验证应失败
    AuthenticationResult afterLogoutResult = authManager.validateToken(result.token);
    TEST_ASSERT(afterLogoutResult.isSuccess() == false, "登出后Token验证应失败");
    
    TEST_PASS();
}

void test_PermissionManager_authorization() {
    TEST_CASE("PermissionManager - 授权");
    
    PermissionManager& authManager = PermissionManager::getInstance();
    if (!authManager.isInitialized()) {
        authManager.initialize();
    }
    
    // 创建测试用户
    UserConfig consumerConfig;
    consumerConfig.username = "test_consumer";
    consumerConfig.role = UserRole::CONSUMER;
    authManager.createUser(consumerConfig);
    
    UserPtr consumerUser = authManager.getUser("test_consumer");
    if (consumerUser) {
        consumerUser->setPassword("consumer123");
        consumerUser->addAllowedTopic("allowed.topic");
    }
    
    // 登录
    AuthenticationResult consumerResult = authManager.login("test_consumer", "consumer123");
    TEST_ASSERT(consumerResult.isSuccess() == true, "消费者登录应成功");
    
    // 测试权限检查
    AuthorizationResult consumePerm = authManager.canConsume(consumerResult.token, "allowed.topic");
    TEST_ASSERT(consumePerm.allowed == true, "消费者应能消费允许的主题");
    
    AuthorizationResult publishPerm = authManager.canPublish(consumerResult.token, "allowed.topic");
    TEST_ASSERT(publishPerm.allowed == false, "消费者不应能发布消息");
    
    // 测试管理员权限
    AuthenticationResult adminResult = authManager.login("admin", "admin123");
    AuthorizationResult isAdmin = authManager.isAdmin(adminResult.token);
    TEST_ASSERT(isAdmin.allowed == true, "管理员应通过isAdmin检查");
    
    TEST_PASS();
}

// ========================================================================
// 主测试函数
// ========================================================================
int main() {
    std::cout << "============================================================" << std::endl;
    std::cout << "    高性能消息队列系统 - 核心功能测试" << std::endl;
    std::cout << "============================================================" << std::endl;
    std::cout << std::endl;
    
    // 初始化日志系统
    LoggerConfig logConfig;
    logConfig.minLevel = LogLevel::ERROR;
    logConfig.enableConsoleOutput = true;
    logConfig.enableFileOutput = false;
    Logger::getInstance().initialize(logConfig);
    
    // ========================================================================
    // Message类测试
    // ========================================================================
    std::cout << "------------------------------------------------------------" << std::endl;
    std::cout << "  Message类测试" << std::endl;
    std::cout << "------------------------------------------------------------" << std::endl;
    std::cout << std::endl;
    
    test_Message_basic();
    test_Message_serialization();
    test_Message_retry();
    test_Message_expiration();
    test_Message_priority();
    
    std::cout << std::endl;
    
    // ========================================================================
    // Broker类测试
    // ========================================================================
    std::cout << "------------------------------------------------------------" << std::endl;
    std::cout << "  Broker类测试" << std::endl;
    std::cout << "------------------------------------------------------------" << std::endl;
    std::cout << std::endl;
    
    test_Broker_initialization();
    test_Broker_topic_management();
    test_Broker_message_flow();
    
    std::cout << std::endl;
    
    // ========================================================================
    // 生产者和消费者测试
    // ========================================================================
    std::cout << "------------------------------------------------------------" << std::endl;
    std::cout << "  生产者和消费者测试" << std::endl;
    std::cout << "------------------------------------------------------------" << std::endl;
    std::cout << std::endl;
    
    test_Producer_basic();
    test_Consumer_basic();
    
    std::cout << std::endl;
    
    // ========================================================================
    // 消息过滤测试
    // ========================================================================
    std::cout << "------------------------------------------------------------" << std::endl;
    std::cout << "  消息过滤测试" << std::endl;
    std::cout << "------------------------------------------------------------" << std::endl;
    std::cout << std::endl;
    
    test_MessageFilter_priority();
    test_MessageFilter_property();
    test_MessageFilter_composite();
    
    std::cout << std::endl;
    
    // ========================================================================
    // 权限管理测试
    // ========================================================================
    std::cout << "------------------------------------------------------------" << std::endl;
    std::cout << "  权限管理测试" << std::endl;
    std::cout << "------------------------------------------------------------" << std::endl;
    std::cout << std::endl;
    
    test_User_basic();
    test_User_permissions();
    test_PermissionManager_authentication();
    test_PermissionManager_authorization();
    
    std::cout << std::endl;
    
    // ========================================================================
    // 清理
    // ========================================================================
    
    // 停止Broker
    Broker& broker = Broker::getInstance();
    if (broker.isRunning()) {
        broker.stop();
    }
    
    // 停止日志系统
    Logger::getInstance().shutdown();
    
    // ========================================================================
    // 测试总结
    // ========================================================================
    std::cout << "============================================================" << std::endl;
    std::cout << "  测试总结" << std::endl;
    std::cout << "============================================================" << std::endl;
    std::cout << std::endl;
    
    int totalTests = g_passedTests + g_failedTests;
    
    std::cout << "  总测试数: " << totalTests << std::endl;
    std::cout << "  通过:     " << g_passedTests << std::endl;
    std::cout << "  失败:     " << g_failedTests << std::endl;
    std::cout << std::endl;
    
    if (g_failedTests == 0) {
        std::cout << "  所有测试通过!" << std::endl;
        std::cout << std::endl;
        return 0;
    } else {
        std::cout << "  有测试失败!" << std::endl;
        std::cout << std::endl;
        return 1;
    }
}
