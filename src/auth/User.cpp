/**
 * @file User.cpp
 * @brief 高性能消息队列系统 - 用户实现
 * 
 * 本文件实现了User类的核心方法。
 * 
 * @author High Performance MQ Team
 * @version 1.0
 * @date 2026-04-29
 */

#include "User.h"
#include <sstream>
#include <iomanip>
#include <functional>
#include <algorithm>

namespace mq {
namespace auth {

// ==================== User 实现 ====================

User::User(const std::string& username, UserRole role) {
    m_config.username = username;
    m_config.role = role;
    m_config.isActive = true;
    m_config.createdAt = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()
    ).count();
    
    // 初始化权限
    m_permissions = getRolePermissions(role);
}

User::User(const UserConfig& config)
    : m_config(config) {
    if (m_config.createdAt == 0) {
        m_config.createdAt = std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch()
        ).count();
    }
    
    // 初始化权限
    m_permissions = getRolePermissions(m_config.role);
    
    // 添加自定义权限
    for (const auto& perm : m_config.customPermissions) {
        m_permissions.insert(perm);
    }
}

std::string User::encryptPassword(const std::string& password) const {
    // 简单的哈希实现（实际应用中应该使用更安全的加密算法如bcrypt）
    std::hash<std::string> hasher;
    size_t hash = hasher(password);
    
    std::ostringstream oss;
    oss << std::hex << std::setw(16) << std::setfill('0') << hash;
    return oss.str();
}

bool User::verifyEncryptedPassword(const std::string& plainPassword,
                                     const std::string& encryptedPassword) const {
    std::string encrypted = encryptPassword(plainPassword);
    return encrypted == encryptedPassword;
}

std::unordered_set<Permission> User::getRolePermissions(UserRole role) {
    std::unordered_set<Permission> permissions;
    
    switch (role) {
        case UserRole::SUPER_ADMIN:
            // 超级管理员拥有所有权限
            permissions.insert(Permission::MESSAGE_PUBLISH);
            permissions.insert(Permission::MESSAGE_CONSUME);
            permissions.insert(Permission::MESSAGE_ACK);
            permissions.insert(Permission::MESSAGE_SEARCH);
            permissions.insert(Permission::TOPIC_CREATE);
            permissions.insert(Permission::TOPIC_DELETE);
            permissions.insert(Permission::TOPIC_READ);
            permissions.insert(Permission::TOPIC_WRITE);
            permissions.insert(Permission::TOPIC_CONFIG);
            permissions.insert(Permission::QUEUE_CREATE);
            permissions.insert(Permission::QUEUE_DELETE);
            permissions.insert(Permission::QUEUE_READ);
            permissions.insert(Permission::QUEUE_WRITE);
            permissions.insert(Permission::QUEUE_CONFIG);
            permissions.insert(Permission::USER_CREATE);
            permissions.insert(Permission::USER_DELETE);
            permissions.insert(Permission::USER_READ);
            permissions.insert(Permission::USER_UPDATE);
            permissions.insert(Permission::USER_PERMISSION);
            permissions.insert(Permission::SYSTEM_MONITOR);
            permissions.insert(Permission::SYSTEM_CONFIG);
            permissions.insert(Permission::SYSTEM_SHUTDOWN);
            permissions.insert(Permission::SYSTEM_BACKUP);
            permissions.insert(Permission::DLQ_READ);
            permissions.insert(Permission::DLQ_WRITE);
            permissions.insert(Permission::DLQ_CONFIG);
            break;
            
        case UserRole::ADMIN:
            // 管理员拥有大部分权限
            permissions.insert(Permission::MESSAGE_PUBLISH);
            permissions.insert(Permission::MESSAGE_CONSUME);
            permissions.insert(Permission::MESSAGE_ACK);
            permissions.insert(Permission::MESSAGE_SEARCH);
            permissions.insert(Permission::TOPIC_CREATE);
            permissions.insert(Permission::TOPIC_DELETE);
            permissions.insert(Permission::TOPIC_READ);
            permissions.insert(Permission::TOPIC_WRITE);
            permissions.insert(Permission::TOPIC_CONFIG);
            permissions.insert(Permission::QUEUE_CREATE);
            permissions.insert(Permission::QUEUE_DELETE);
            permissions.insert(Permission::QUEUE_READ);
            permissions.insert(Permission::QUEUE_WRITE);
            permissions.insert(Permission::QUEUE_CONFIG);
            permissions.insert(Permission::USER_CREATE);
            permissions.insert(Permission::USER_DELETE);
            permissions.insert(Permission::USER_READ);
            permissions.insert(Permission::USER_UPDATE);
            permissions.insert(Permission::SYSTEM_MONITOR);
            permissions.insert(Permission::SYSTEM_CONFIG);
            permissions.insert(Permission::DLQ_READ);
            permissions.insert(Permission::DLQ_WRITE);
            permissions.insert(Permission::DLQ_CONFIG);
            break;
            
        case UserRole::OPERATOR:
            // 操作员可以管理主题和队列
            permissions.insert(Permission::MESSAGE_PUBLISH);
            permissions.insert(Permission::MESSAGE_CONSUME);
            permissions.insert(Permission::MESSAGE_ACK);
            permissions.insert(Permission::MESSAGE_SEARCH);
            permissions.insert(Permission::TOPIC_CREATE);
            permissions.insert(Permission::TOPIC_DELETE);
            permissions.insert(Permission::TOPIC_READ);
            permissions.insert(Permission::TOPIC_WRITE);
            permissions.insert(Permission::TOPIC_CONFIG);
            permissions.insert(Permission::QUEUE_CREATE);
            permissions.insert(Permission::QUEUE_DELETE);
            permissions.insert(Permission::QUEUE_READ);
            permissions.insert(Permission::QUEUE_WRITE);
            permissions.insert(Permission::QUEUE_CONFIG);
            permissions.insert(Permission::SYSTEM_MONITOR);
            permissions.insert(Permission::DLQ_READ);
            break;
            
        case UserRole::PRODUCER:
            // 生产者只能发布消息
            permissions.insert(Permission::MESSAGE_PUBLISH);
            permissions.insert(Permission::TOPIC_READ);
            break;
            
        case UserRole::CONSUMER:
            // 消费者只能消费消息
            permissions.insert(Permission::MESSAGE_CONSUME);
            permissions.insert(Permission::MESSAGE_ACK);
            permissions.insert(Permission::TOPIC_READ);
            break;
            
        case UserRole::VIEWER:
            // 观察者只能查看
            permissions.insert(Permission::TOPIC_READ);
            permissions.insert(Permission::QUEUE_READ);
            permissions.insert(Permission::SYSTEM_MONITOR);
            break;
            
        case UserRole::GUEST:
        default:
            // 访客没有权限
            break;
    }
    
    return permissions;
}

void User::setPassword(const std::string& password) {
    std::lock_guard<std::mutex> lock(m_mutex);
    m_config.password = encryptPassword(password);
}

void User::updateLastLogin() {
    std::lock_guard<std::mutex> lock(m_mutex);
    m_config.lastLoginAt = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()
    ).count();
}

bool User::hasPermission(Permission permission) const {
    std::lock_guard<std::mutex> lock(m_mutex);
    return m_permissions.find(permission) != m_permissions.end();
}

bool User::canAccessTopic(const std::string& topic) const {
    std::lock_guard<std::mutex> lock(m_mutex);
    
    // 如果没有配置允许的主题，则允许访问所有主题
    if (m_config.allowedTopics.empty()) {
        return true;
    }
    
    return m_config.allowedTopics.find(topic) != m_config.allowedTopics.end();
}

bool User::canAccessQueue(const std::string& queue) const {
    std::lock_guard<std::mutex> lock(m_mutex);
    
    // 如果没有配置允许的队列，则允许访问所有队列
    if (m_config.allowedQueues.empty()) {
        return true;
    }
    
    return m_config.allowedQueues.find(queue) != m_config.allowedQueues.end();
}

bool User::canPublish(const std::string& topic) const {
    return hasPermission(Permission::MESSAGE_PUBLISH) && canAccessTopic(topic);
}

bool User::canConsume(const std::string& topic) const {
    return hasPermission(Permission::MESSAGE_CONSUME) && canAccessTopic(topic);
}

bool User::verifyPassword(const std::string& password) const {
    std::lock_guard<std::mutex> lock(m_mutex);
    return verifyEncryptedPassword(password, m_config.password);
}

void User::addCustomPermission(Permission permission) {
    std::lock_guard<std::mutex> lock(m_mutex);
    m_permissions.insert(permission);
    m_config.customPermissions.insert(permission);
}

void User::removeCustomPermission(Permission permission) {
    std::lock_guard<std::mutex> lock(m_mutex);
    m_permissions.erase(permission);
    m_config.customPermissions.erase(permission);
}

void User::addAllowedTopic(const std::string& topic) {
    std::lock_guard<std::mutex> lock(m_mutex);
    m_config.allowedTopics.insert(topic);
}

void User::removeAllowedTopic(const std::string& topic) {
    std::lock_guard<std::mutex> lock(m_mutex);
    m_config.allowedTopics.erase(topic);
}

void User::addAllowedQueue(const std::string& queue) {
    std::lock_guard<std::mutex> lock(m_mutex);
    m_config.allowedQueues.insert(queue);
}

void User::removeAllowedQueue(const std::string& queue) {
    std::lock_guard<std::mutex> lock(m_mutex);
    m_config.allowedQueues.erase(queue);
}

std::string User::roleToString(UserRole role) {
    switch (role) {
        case UserRole::SUPER_ADMIN: return "SUPER_ADMIN";
        case UserRole::ADMIN: return "ADMIN";
        case UserRole::OPERATOR: return "OPERATOR";
        case UserRole::PRODUCER: return "PRODUCER";
        case UserRole::CONSUMER: return "CONSUMER";
        case UserRole::VIEWER: return "VIEWER";
        case UserRole::GUEST: return "GUEST";
        default: return "UNKNOWN";
    }
}

UserRole User::stringToRole(const std::string& roleStr) {
    std::string upper = roleStr;
    std::transform(upper.begin(), upper.end(), upper.begin(), ::toupper);
    
    if (upper == "SUPER_ADMIN") return UserRole::SUPER_ADMIN;
    if (upper == "ADMIN") return UserRole::ADMIN;
    if (upper == "OPERATOR") return UserRole::OPERATOR;
    if (upper == "PRODUCER") return UserRole::PRODUCER;
    if (upper == "CONSUMER") return UserRole::CONSUMER;
    if (upper == "VIEWER") return UserRole::VIEWER;
    return UserRole::GUEST;
}

std::string User::permissionToString(Permission permission) {
    switch (permission) {
        case Permission::MESSAGE_PUBLISH: return "MESSAGE_PUBLISH";
        case Permission::MESSAGE_CONSUME: return "MESSAGE_CONSUME";
        case Permission::MESSAGE_ACK: return "MESSAGE_ACK";
        case Permission::MESSAGE_SEARCH: return "MESSAGE_SEARCH";
        case Permission::TOPIC_CREATE: return "TOPIC_CREATE";
        case Permission::TOPIC_DELETE: return "TOPIC_DELETE";
        case Permission::TOPIC_READ: return "TOPIC_READ";
        case Permission::TOPIC_WRITE: return "TOPIC_WRITE";
        case Permission::TOPIC_CONFIG: return "TOPIC_CONFIG";
        case Permission::QUEUE_CREATE: return "QUEUE_CREATE";
        case Permission::QUEUE_DELETE: return "QUEUE_DELETE";
        case Permission::QUEUE_READ: return "QUEUE_READ";
        case Permission::QUEUE_WRITE: return "QUEUE_WRITE";
        case Permission::QUEUE_CONFIG: return "QUEUE_CONFIG";
        case Permission::USER_CREATE: return "USER_CREATE";
        case Permission::USER_DELETE: return "USER_DELETE";
        case Permission::USER_READ: return "USER_READ";
        case Permission::USER_UPDATE: return "USER_UPDATE";
        case Permission::USER_PERMISSION: return "USER_PERMISSION";
        case Permission::SYSTEM_MONITOR: return "SYSTEM_MONITOR";
        case Permission::SYSTEM_CONFIG: return "SYSTEM_CONFIG";
        case Permission::SYSTEM_SHUTDOWN: return "SYSTEM_SHUTDOWN";
        case Permission::SYSTEM_BACKUP: return "SYSTEM_BACKUP";
        case Permission::DLQ_READ: return "DLQ_READ";
        case Permission::DLQ_WRITE: return "DLQ_WRITE";
        case Permission::DLQ_CONFIG: return "DLQ_CONFIG";
        default: return "UNKNOWN";
    }
}

} // namespace auth
} // namespace mq
