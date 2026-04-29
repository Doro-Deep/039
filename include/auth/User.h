/**
 * @file User.h
 * @brief 高性能消息队列系统 - 用户定义
 * 
 * 本文件定义了用户系统：
 * - User: 用户类
 * - UserRole: 用户角色枚举
 * - Permission: 权限枚举
 * - UserConfig: 用户配置结构
 * 
 * 用户系统用于权限控制和身份验证。
 * 
 * @author High Performance MQ Team
 * @version 1.0
 * @date 2026-04-29
 */

#ifndef USER_H
#define USER_H

#include <string>
#include <unordered_set>
#include <unordered_map>
#include <chrono>
#include <memory>
#include <mutex>

namespace mq {
namespace auth {

/**
 * @enum UserRole
 * @brief 用户角色枚举
 * 
 * 定义了系统中的用户角色，不同角色有不同的权限。
 */
enum class UserRole : int {
    GUEST = 0,           ///< 访客：最低权限，只能查看公开信息
    VIEWER = 1,          ///< 观察者：可以查看系统状态和统计
    CONSUMER = 2,        ///< 消费者：可以消费消息
    PRODUCER = 3,        ///< 生产者：可以发布消息
    OPERATOR = 4,        ///< 操作员：可以管理主题和队列
    ADMIN = 5,           ///< 管理员：可以管理用户和权限
    SUPER_ADMIN = 6      ///< 超级管理员：拥有所有权限
};

/**
 * @enum Permission
 * @brief 权限枚举
 * 
 * 定义了系统中的细粒度权限。
 */
enum class Permission : int {
    // 消息相关权限
    MESSAGE_PUBLISH = 0,           ///< 发布消息
    MESSAGE_CONSUME = 1,           ///< 消费消息
    MESSAGE_ACK = 2,               ///< 确认消息
    MESSAGE_SEARCH = 3,            ///< 搜索消息
    
    // 主题相关权限
    TOPIC_CREATE = 10,             ///< 创建主题
    TOPIC_DELETE = 11,             ///< 删除主题
    TOPIC_READ = 12,               ///< 读取主题信息
    TOPIC_WRITE = 13,              ///< 写入主题
    TOPIC_CONFIG = 14,             ///< 配置主题
    
    // 队列相关权限
    QUEUE_CREATE = 20,             ///< 创建队列
    QUEUE_DELETE = 21,             ///< 删除队列
    QUEUE_READ = 22,               ///< 读取队列信息
    QUEUE_WRITE = 23,              ///< 写入队列
    QUEUE_CONFIG = 24,              ///< 配置队列
    
    // 用户管理权限
    USER_CREATE = 30,              ///< 创建用户
    USER_DELETE = 31,              ///< 删除用户
    USER_READ = 32,                ///< 读取用户信息
    USER_UPDATE = 33,              ///< 更新用户信息
    USER_PERMISSION = 34,          ///< 管理用户权限
    
    // 系统管理权限
    SYSTEM_MONITOR = 40,           ///< 系统监控
    SYSTEM_CONFIG = 41,            ///< 系统配置
    SYSTEM_SHUTDOWN = 42,          ///< 系统关闭
    SYSTEM_BACKUP = 43,             ///< 系统备份
    
    // 死信队列权限
    DLQ_READ = 50,                 ///< 读取死信队列
    DLQ_WRITE = 51,                ///< 写入死信队列
    DLQ_CONFIG = 52                 ///< 配置死信队列
};

/**
 * @struct UserConfig
 * @brief 用户配置结构
 */
struct UserConfig {
    std::string username;              ///< 用户名
    std::string password;              ///< 密码（加密后）
    std::string email;                 ///< 邮箱
    std::string displayName;           ///< 显示名称
    UserRole role;                      ///< 用户角色
    bool isActive;                       ///< 是否激活
    int64_t createdAt;                   ///< 创建时间
    int64_t lastLoginAt;                 ///< 最后登录时间
    int64_t tokenExpiryTime;             ///< Token过期时间
    std::unordered_set<std::string> allowedTopics;   ///< 允许访问的主题
    std::unordered_set<std::string> allowedQueues;   ///< 允许访问的队列
    std::unordered_set<Permission> customPermissions; ///< 自定义权限
    
    /**
     * @brief 默认构造函数
     */
    UserConfig()
        : role(UserRole::GUEST)
        , isActive(true)
        , createdAt(0)
        , lastLoginAt(0)
        , tokenExpiryTime(0)
    {}
};

/**
 * @class User
 * @brief 用户类
 * 
 * 表示系统中的一个用户，包含用户信息、角色和权限。
 */
class User {
public:
    /**
     * @brief 构造函数
     * @param username 用户名
     * @param role 用户角色
     */
    User(const std::string& username, UserRole role = UserRole::GUEST);
    
    /**
     * @brief 构造函数
     * @param config 用户配置
     */
    explicit User(const UserConfig& config);
    
    /**
     * @brief 析构函数
     */
    ~User() = default;
    
    // ==================== Getter 方法 ====================
    
    /**
     * @brief 获取用户名
     * @return 用户名
     */
    const std::string& getUsername() const { return m_config.username; }
    
    /**
     * @brief 获取用户角色
     * @return 用户角色
     */
    UserRole getRole() const { return m_config.role; }
    
    /**
     * @brief 获取邮箱
     * @return 邮箱
     */
    const std::string& getEmail() const { return m_config.email; }
    
    /**
     * @brief 获取显示名称
     * @return 显示名称
     */
    const std::string& getDisplayName() const { return m_config.displayName; }
    
    /**
     * @brief 检查用户是否激活
     * @return true 如果激活；false 否则
     */
    bool isActive() const { return m_config.isActive; }
    
    /**
     * @brief 获取创建时间
     * @return 创建时间戳
     */
    int64_t getCreatedAt() const { return m_config.createdAt; }
    
    /**
     * @brief 获取最后登录时间
     * @return 最后登录时间戳
     */
    int64_t getLastLoginAt() const { return m_config.lastLoginAt; }
    
    /**
     * @brief 获取用户配置
     * @return 用户配置的常量引用
     */
    const UserConfig& getConfig() const { return m_config; }
    
    // ==================== Setter 方法 ====================
    
    /**
     * @brief 设置密码
     * @param password 密码（明文）
     */
    void setPassword(const std::string& password);
    
    /**
     * @brief 设置邮箱
     * @param email 邮箱
     */
    void setEmail(const std::string& email) { m_config.email = email; }
    
    /**
     * @brief 设置显示名称
     * @param name 显示名称
     */
    void setDisplayName(const std::string& name) { m_config.displayName = name; }
    
    /**
     * @brief 设置用户角色
     * @param role 用户角色
     */
    void setRole(UserRole role) { m_config.role = role; }
    
    /**
     * @brief 激活/禁用用户
     * @param active 是否激活
     */
    void setActive(bool active) { m_config.isActive = active; }
    
    /**
     * @brief 更新最后登录时间
     */
    void updateLastLogin();
    
    // ==================== 权限检查方法 ====================
    
    /**
     * @brief 检查是否有指定权限
     * @param permission 权限
     * @return true 如果有权限；false 否则
     */
    bool hasPermission(Permission permission) const;
    
    /**
     * @brief 检查是否可以访问指定主题
     * @param topic 主题名称
     * @return true 如果可以访问；false 否则
     */
    bool canAccessTopic(const std::string& topic) const;
    
    /**
     * @brief 检查是否可以访问指定队列
     * @param queue 队列名称
     * @return true 如果可以访问；false 否则
     */
    bool canAccessQueue(const std::string& queue) const;
    
    /**
     * @brief 检查是否可以发布消息到指定主题
     * @param topic 主题名称
     * @return true 如果可以发布；false 否则
     */
    bool canPublish(const std::string& topic) const;
    
    /**
     * @brief 检查是否可以从指定主题消费消息
     * @param topic 主题名称
     * @return true 如果可以消费；false 否则
     */
    bool canConsume(const std::string& topic) const;
    
    /**
     * @brief 验证密码
     * @param password 密码（明文）
     * @return true 如果密码正确；false 否则
     */
    bool verifyPassword(const std::string& password) const;
    
    // ==================== 权限管理方法 ====================
    
    /**
     * @brief 添加自定义权限
     * @param permission 权限
     */
    void addCustomPermission(Permission permission);
    
    /**
     * @brief 移除自定义权限
     * @param permission 权限
     */
    void removeCustomPermission(Permission permission);
    
    /**
     * @brief 添加允许访问的主题
     * @param topic 主题名称
     */
    void addAllowedTopic(const std::string& topic);
    
    /**
     * @brief 移除允许访问的主题
     * @param topic 主题名称
     */
    void removeAllowedTopic(const std::string& topic);
    
    /**
     * @brief 添加允许访问的队列
     * @param queue 队列名称
     */
    void addAllowedQueue(const std::string& queue);
    
    /**
     * @brief 移除允许访问的队列
     * @param queue 队列名称
     */
    void removeAllowedQueue(const std::string& queue);
    
    /**
     * @brief 获取角色名称
     * @param role 角色
     * @return 角色名称字符串
     */
    static std::string roleToString(UserRole role);
    
    /**
     * @brief 从字符串解析角色
     * @param roleStr 角色名称字符串
     * @return 用户角色
     */
    static UserRole stringToRole(const std::string& roleStr);
    
    /**
     * @brief 获取权限名称
     * @param permission 权限
     * @return 权限名称字符串
     */
    static std::string permissionToString(Permission permission);

private:
    /**
     * @brief 加密密码
     * @param password 明文密码
     * @return 加密后的密码
     */
    std::string encryptPassword(const std::string& password) const;
    
    /**
     * @brief 验证加密密码
     * @param plainPassword 明文密码
     * @param encryptedPassword 加密密码
     * @return true 如果匹配；false 否则
     */
    bool verifyEncryptedPassword(const std::string& plainPassword,
                                   const std::string& encryptedPassword) const;
    
    /**
     * @brief 获取角色的默认权限集合
     * @param role 用户角色
     * @return 权限集合
     */
    static std::unordered_set<Permission> getRolePermissions(UserRole role);
    
    UserConfig m_config;                    ///< 用户配置
    std::unordered_set<Permission> m_permissions;  ///< 权限集合
    
    mutable std::mutex m_mutex;             ///< 互斥锁
};

/**
 * @brief 用户指针类型定义
 */
using UserPtr = std::shared_ptr<User>;

/**
 * @brief 用户常量指针类型定义
 */
using ConstUserPtr = std::shared_ptr<const User>;

} // namespace auth
} // namespace mq

#endif // USER_H
