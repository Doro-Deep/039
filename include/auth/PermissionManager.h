/**
 * @file PermissionManager.h
 * @brief 高性能消息队列系统 - 权限管理器定义
 * 
 * 本文件定义了权限管理系统：
 * - PermissionManager: 权限管理器类
 * - AuthenticationResult: 认证结果结构
 * - AuthorizationResult: 授权结果结构
 * 
 * 权限管理器负责用户认证、权限检查和会话管理。
 * 
 * @author High Performance MQ Team
 * @version 1.0
 * @date 2026-04-29
 */

#ifndef PERMISSION_MANAGER_H
#define PERMISSION_MANAGER_H

#include "User.h"
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <mutex>
#include <memory>
#include <atomic>
#include <chrono>
#include <random>

namespace mq {
namespace auth {

/**
 * @enum AuthStatus
 * @brief 认证状态枚举
 */
enum class AuthStatus : int {
    SUCCESS = 0,           ///< 认证成功
    INVALID_CREDENTIALS = 1, ///< 凭证无效
    USER_NOT_FOUND = 2,     ///< 用户不存在
    USER_INACTIVE = 3,      ///< 用户未激活
    TOKEN_EXPIRED = 4,      ///< Token过期
    INSUFFICIENT_PERMISSION = 5, ///< 权限不足
    INTERNAL_ERROR = 6      ///< 内部错误
};

/**
 * @struct AuthenticationResult
 * @brief 认证结果结构
 */
struct AuthenticationResult {
    AuthStatus status;       ///< 认证状态
    std::string token;       ///< 认证Token
    std::string username;    ///< 用户名
    UserRole role;           ///< 用户角色
    int64_t expiresAt;       ///< 过期时间
    std::string message;     ///< 提示信息
    
    /**
     * @brief 默认构造函数
     */
    AuthenticationResult()
        : status(AuthStatus::INTERNAL_ERROR)
        , role(UserRole::GUEST)
        , expiresAt(0)
    {}
    
    /**
     * @brief 检查是否成功
     * @return true 如果成功；false 否则
     */
    bool isSuccess() const {
        return status == AuthStatus::SUCCESS;
    }
};

/**
 * @struct AuthorizationResult
 * @brief 授权结果结构
 */
struct AuthorizationResult {
    bool allowed;           ///< 是否允许
    AuthStatus status;      ///< 状态
    std::string message;    ///< 提示信息
    
    /**
     * @brief 默认构造函数
     */
    AuthorizationResult()
        : allowed(false)
        , status(AuthStatus::INSUFFICIENT_PERMISSION)
    {}
    
    /**
     * @brief 构造函数
     * @param a 是否允许
     * @param s 状态
     * @param m 提示信息
     */
    AuthorizationResult(bool a, AuthStatus s, const std::string& m = "")
        : allowed(a)
        , status(s)
        , message(m)
    {}
};

/**
 * @struct Session
 * @brief 会话结构
 */
struct Session {
    std::string token;           ///< Session Token
    std::string username;        ///< 用户名
    int64_t createdAt;           ///< 创建时间
    int64_t expiresAt;           ///< 过期时间
    std::string clientIp;        ///< 客户端IP
    std::string userAgent;       ///< 用户代理
    
    /**
     * @brief 检查是否过期
     * @return true 如果过期；false 否则
     */
    bool isExpired() const {
        int64_t now = std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch()
        ).count();
        return now > expiresAt;
    }
};

/**
 * @class PermissionManager
 * @brief 权限管理器类
 * 
 * PermissionManager负责：
 * 1. 用户管理（创建、删除、更新）
 * 2. 用户认证（登录、登出）
 * 3. 权限检查
 * 4. 会话管理
 * 
 * @note PermissionManager是单例模式。
 */
class PermissionManager {
public:
    /**
     * @brief 获取单例实例
     * @return PermissionManager引用
     */
    static PermissionManager& getInstance();
    
    /**
     * @brief 初始化权限管理器
     * @return true 如果初始化成功；false 否则
     */
    bool initialize();
    
    /**
     * @brief 关闭权限管理器
     */
    void shutdown();
    
    // ==================== 用户管理 ====================
    
    /**
     * @brief 创建用户
     * @param username 用户名
     * @param password 密码
     * @param role 用户角色
     * @return true 如果创建成功；false 否则
     */
    bool createUser(const std::string& username, const std::string& password,
                     UserRole role = UserRole::GUEST);
    
    /**
     * @brief 创建用户（完整配置）
     * @param config 用户配置
     * @return true 如果创建成功；false 否则
     */
    bool createUser(const UserConfig& config);
    
    /**
     * @brief 删除用户
     * @param username 用户名
     * @return true 如果删除成功；false 否则
     */
    bool deleteUser(const std::string& username);
    
    /**
     * @brief 更新用户
     * @param username 用户名
     * @param config 新的用户配置
     * @return true 如果更新成功；false 否则
     */
    bool updateUser(const std::string& username, const UserConfig& config);
    
    /**
     * @brief 获取用户
     * @param username 用户名
     * @return 用户指针，如果不存在则返回nullptr
     */
    UserPtr getUser(const std::string& username);
    
    /**
     * @brief 检查用户是否存在
     * @param username 用户名
     * @return true 如果存在；false 否则
     */
    bool userExists(const std::string& username) const;
    
    /**
     * @brief 获取所有用户名
     * @return 用户名列表
     */
    std::vector<std::string> getAllUsernames() const;
    
    /**
     * @brief 获取用户数量
     * @return 用户数量
     */
    size_t getUserCount() const;
    
    // ==================== 认证管理 ====================
    
    /**
     * @brief 用户登录
     * @param username 用户名
     * @param password 密码
     * @param clientIp 客户端IP（可选）
     * @param userAgent 用户代理（可选）
     * @return 认证结果
     */
    AuthenticationResult login(const std::string& username, const std::string& password,
                                const std::string& clientIp = "",
                                const std::string& userAgent = "");
    
    /**
     * @brief 用户登出
     * @param token 认证Token
     * @return true 如果登出成功；false 否则
     */
    bool logout(const std::string& token);
    
    /**
     * @brief 验证Token
     * @param token 认证Token
     * @return 认证结果
     */
    AuthenticationResult validateToken(const std::string& token);
    
    /**
     * @brief 刷新Token
     * @param token 旧Token
     * @return 新的认证结果
     */
    AuthenticationResult refreshToken(const std::string& token);
    
    // ==================== 权限检查 ====================
    
    /**
     * @brief 检查用户是否有指定权限
     * @param username 用户名
     * @param permission 权限
     * @return 授权结果
     */
    AuthorizationResult checkPermission(const std::string& username, Permission permission);
    
    /**
     * @brief 检查Token是否有指定权限
     * @param token 认证Token
     * @param permission 权限
     * @return 授权结果
     */
    AuthorizationResult checkPermissionByToken(const std::string& token, Permission permission);
    
    /**
     * @brief 检查是否可以发布消息
     * @param token 认证Token
     * @param topic 主题名称
     * @return 授权结果
     */
    AuthorizationResult canPublish(const std::string& token, const std::string& topic);
    
    /**
     * @brief 检查是否可以消费消息
     * @param token 认证Token
     * @param topic 主题名称
     * @return 授权结果
     */
    AuthorizationResult canConsume(const std::string& token, const std::string& topic);
    
    /**
     * @brief 检查是否可以管理主题
     * @param token 认证Token
     * @param topic 主题名称
     * @return 授权结果
     */
    AuthorizationResult canManageTopic(const std::string& token, const std::string& topic);
    
    /**
     * @brief 检查是否是管理员
     * @param token 认证Token
     * @return 授权结果
     */
    AuthorizationResult isAdmin(const std::string& token);
    
    // ==================== 会话管理 ====================
    
    /**
     * @brief 获取会话
     * @param token Token
     * @return 会话指针，如果不存在则返回nullptr
     */
    std::shared_ptr<Session> getSession(const std::string& token);
    
    /**
     * @brief 销毁会话
     * @param token Token
     * @return true 如果成功；false 否则
     */
    bool destroySession(const std::string& token);
    
    /**
     * @brief 清理过期会话
     * @return 清理的会话数量
     */
    size_t cleanExpiredSessions();
    
    /**
     * @brief 获取活跃会话数量
     * @return 活跃会话数量
     */
    size_t getActiveSessionCount() const;
    
    // ==================== 默认用户 ====================
    
    /**
     * @brief 创建默认管理员用户
     * 
     * 默认用户名: admin
     * 默认密码: admin123
     * 默认角色: SUPER_ADMIN
     */
    void createDefaultAdmin();
    
    /**
     * @brief 创建默认访客用户
     * 
     * 默认用户名: guest
     * 默认密码: guest
     * 默认角色: GUEST
     */
    void createDefaultGuest();
    
    /**
     * @brief 禁用拷贝构造函数
     */
    PermissionManager(const PermissionManager&) = delete;
    
    /**
     * @brief 禁用拷贝赋值运算符
     */
    PermissionManager& operator=(const PermissionManager&) = delete;

private:
    /**
     * @brief 构造函数（私有，单例模式）
     */
    PermissionManager();
    
    /**
     * @brief 析构函数
     */
    ~PermissionManager();
    
    /**
     * @brief 生成Token
     * @param username 用户名
     * @return 生成的Token
     */
    std::string generateToken(const std::string& username);
    
    /**
     * @brief 从Token获取用户名
     * @param token Token
     * @return 用户名，如果Token无效则返回空字符串
     */
    std::string getUsernameFromToken(const std::string& token);
    
    std::unordered_map<std::string, UserPtr> m_users;          ///< 用户映射
    std::unordered_map<std::string, std::shared_ptr<Session>> m_sessions;  ///< 会话映射
    
    std::atomic<bool> m_isInitialized{false};                   ///< 是否已初始化
    std::atomic<int64_t> m_tokenExpiryMs{3600000};             ///< Token过期时间（1小时）
    
    mutable std::mutex m_usersMutex;                             ///< 用户互斥锁
    mutable std::mutex m_sessionsMutex;                          ///< 会话互斥锁
    
    std::mt19937_64 m_randomGenerator;                           ///< 随机数生成器
};

} // namespace auth
} // namespace mq

#endif // PERMISSION_MANAGER_H
