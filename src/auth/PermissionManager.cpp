/**
 * @file PermissionManager.cpp
 * @brief 高性能消息队列系统 - 权限管理器实现
 * 
 * 本文件实现了PermissionManager类的核心方法。
 * 
 * @author High Performance MQ Team
 * @version 1.0
 * @date 2026-04-29
 */

#include "PermissionManager.h"
#include <sstream>
#include <iomanip>
#include <chrono>

namespace mq {
namespace auth {

// ==================== PermissionManager 实现 ====================

PermissionManager::PermissionManager()
    : m_randomGenerator(
        std::chrono::steady_clock::now().time_since_epoch().count()
    ) {
}

PermissionManager::~PermissionManager() {
    shutdown();
}

PermissionManager& PermissionManager::getInstance() {
    static PermissionManager instance;
    return instance;
}

bool PermissionManager::initialize() {
    if (m_isInitialized.load()) {
        return true;
    }
    
    // 创建默认用户
    createDefaultAdmin();
    createDefaultGuest();
    
    m_isInitialized.store(true);
    return true;
}

void PermissionManager::shutdown() {
    if (!m_isInitialized.load()) {
        return;
    }
    
    // 清理所有会话
    std::lock_guard<std::mutex> lock(m_sessionsMutex);
    m_sessions.clear();
    
    m_isInitialized.store(false);
}

// ==================== 用户管理 ====================

bool PermissionManager::createUser(const std::string& username, const std::string& password,
                                     UserRole role) {
    UserConfig config;
    config.username = username;
    config.role = role;
    config.isActive = true;
    
    return createUser(config);
}

bool PermissionManager::createUser(const UserConfig& config) {
    if (config.username.empty()) {
        return false;
    }
    
    std::lock_guard<std::mutex> lock(m_usersMutex);
    
    // 检查用户是否已存在
    if (m_users.find(config.username) != m_users.end()) {
        return false;
    }
    
    UserPtr user = std::make_shared<User>(config);
    
    // 如果配置中有密码，设置密码
    if (!config.password.empty()) {
        user->setPassword(config.password);
    }
    
    m_users[config.username] = user;
    
    return true;
}

bool PermissionManager::deleteUser(const std::string& username) {
    std::lock_guard<std::mutex> lock(m_usersMutex);
    
    auto it = m_users.find(username);
    if (it == m_users.end()) {
        return false;
    }
    
    m_users.erase(it);
    
    // 同时清理该用户的所有会话
    std::lock_guard<std::mutex> sessionsLock(m_sessionsMutex);
    std::vector<std::string> tokensToRemove;
    for (const auto& [token, session] : m_sessions) {
        if (session->username == username) {
            tokensToRemove.push_back(token);
        }
    }
    for (const auto& token : tokensToRemove) {
        m_sessions.erase(token);
    }
    
    return true;
}

bool PermissionManager::updateUser(const std::string& username, const UserConfig& config) {
    std::lock_guard<std::mutex> lock(m_usersMutex);
    
    auto it = m_users.find(username);
    if (it == m_users.end()) {
        return false;
    }
    
    // 简化实现：直接替换用户
    UserPtr newUser = std::make_shared<User>(config);
    m_users[username] = newUser;
    
    return true;
}

UserPtr PermissionManager::getUser(const std::string& username) {
    std::lock_guard<std::mutex> lock(m_usersMutex);
    
    auto it = m_users.find(username);
    if (it != m_users.end()) {
        return it->second;
    }
    
    return nullptr;
}

bool PermissionManager::userExists(const std::string& username) const {
    std::lock_guard<std::mutex> lock(m_usersMutex);
    return m_users.find(username) != m_users.end();
}

std::vector<std::string> PermissionManager::getAllUsernames() const {
    std::lock_guard<std::mutex> lock(m_usersMutex);
    
    std::vector<std::string> usernames;
    usernames.reserve(m_users.size());
    
    for (const auto& [username, user] : m_users) {
        usernames.push_back(username);
    }
    
    return usernames;
}

size_t PermissionManager::getUserCount() const {
    std::lock_guard<std::mutex> lock(m_usersMutex);
    return m_users.size();
}

// ==================== 认证管理 ====================

std::string PermissionManager::generateToken(const std::string& username) {
    std::uniform_int_distribution<uint64_t> dis;
    
    uint64_t part1 = dis(m_randomGenerator);
    uint64_t part2 = dis(m_randomGenerator);
    uint64_t part3 = dis(m_randomGenerator);
    
    std::ostringstream oss;
    oss << username << "_"
        << std::hex << std::setw(16) << std::setfill('0') << part1
        << std::hex << std::setw(16) << std::setfill('0') << part2
        << std::hex << std::setw(16) << std::setfill('0') << part3;
    
    return oss.str();
}

std::string PermissionManager::getUsernameFromToken(const std::string& token) {
    // 格式: username_xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
    size_t underscorePos = token.find('_');
    if (underscorePos == std::string::npos) {
        return "";
    }
    
    return token.substr(0, underscorePos);
}

AuthenticationResult PermissionManager::login(const std::string& username, const std::string& password,
                                                const std::string& clientIp,
                                                const std::string& userAgent) {
    AuthenticationResult result;
    
    std::lock_guard<std::mutex> lock(m_usersMutex);
    
    auto it = m_users.find(username);
    if (it == m_users.end()) {
        result.status = AuthStatus::USER_NOT_FOUND;
        result.message = "User not found";
        return result;
    }
    
    UserPtr user = it->second;
    
    // 检查用户是否激活
    if (!user->isActive()) {
        result.status = AuthStatus::USER_INACTIVE;
        result.message = "User is inactive";
        return result;
    }
    
    // 验证密码
    if (!user->verifyPassword(password)) {
        result.status = AuthStatus::INVALID_CREDENTIALS;
        result.message = "Invalid password";
        return result;
    }
    
    // 更新最后登录时间
    user->updateLastLogin();
    
    // 生成Token
    std::string token = generateToken(username);
    int64_t now = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()
    ).count();
    int64_t expiresAt = now + m_tokenExpiryMs.load();
    
    // 创建会话
    {
        std::lock_guard<std::mutex> sessionsLock(m_sessionsMutex);
        
        auto session = std::make_shared<Session>();
        session->token = token;
        session->username = username;
        session->createdAt = now;
        session->expiresAt = expiresAt;
        session->clientIp = clientIp;
        session->userAgent = userAgent;
        
        m_sessions[token] = session;
    }
    
    // 构建成功结果
    result.status = AuthStatus::SUCCESS;
    result.token = token;
    result.username = username;
    result.role = user->getRole();
    result.expiresAt = expiresAt;
    result.message = "Login successful";
    
    return result;
}

bool PermissionManager::logout(const std::string& token) {
    std::lock_guard<std::mutex> lock(m_sessionsMutex);
    
    auto it = m_sessions.find(token);
    if (it != m_sessions.end()) {
        m_sessions.erase(it);
        return true;
    }
    
    return false;
}

AuthenticationResult PermissionManager::validateToken(const std::string& token) {
    AuthenticationResult result;
    
    std::lock_guard<std::mutex> lock(m_sessionsMutex);
    
    auto it = m_sessions.find(token);
    if (it == m_sessions.end()) {
        result.status = AuthStatus::INVALID_CREDENTIALS;
        result.message = "Invalid token";
        return result;
    }
    
    std::shared_ptr<Session> session = it->second;
    
    // 检查是否过期
    if (session->isExpired()) {
        // 清理过期会话
        m_sessions.erase(it);
        result.status = AuthStatus::TOKEN_EXPIRED;
        result.message = "Token expired";
        return result;
    }
    
    // 获取用户信息
    std::lock_guard<std::mutex> usersLock(m_usersMutex);
    auto userIt = m_users.find(session->username);
    if (userIt == m_users.end()) {
        result.status = AuthStatus::USER_NOT_FOUND;
        result.message = "User not found";
        return result;
    }
    
    UserPtr user = userIt->second;
    
    // 检查用户是否激活
    if (!user->isActive()) {
        result.status = AuthStatus::USER_INACTIVE;
        result.message = "User is inactive";
        return result;
    }
    
    // 构建成功结果
    result.status = AuthStatus::SUCCESS;
    result.token = token;
    result.username = session->username;
    result.role = user->getRole();
    result.expiresAt = session->expiresAt;
    result.message = "Token valid";
    
    return result;
}

AuthenticationResult PermissionManager::refreshToken(const std::string& token) {
    AuthenticationResult result;
    
    // 首先验证旧Token
    AuthenticationResult validateResult = validateToken(token);
    if (!validateResult.isSuccess()) {
        return validateResult;
    }
    
    std::string username = validateResult.username;
    
    // 销毁旧会话
    logout(token);
    
    // 获取用户信息
    UserPtr user = getUser(username);
    if (!user) {
        result.status = AuthStatus::USER_NOT_FOUND;
        result.message = "User not found";
        return result;
    }
    
    // 生成新Token
    std::string newToken = generateToken(username);
    int64_t now = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()
    ).count();
    int64_t expiresAt = now + m_tokenExpiryMs.load();
    
    // 创建新会话
    {
        std::lock_guard<std::mutex> sessionsLock(m_sessionsMutex);
        
        auto session = std::make_shared<Session>();
        session->token = newToken;
        session->username = username;
        session->createdAt = now;
        session->expiresAt = expiresAt;
        
        m_sessions[newToken] = session;
    }
    
    // 构建结果
    result.status = AuthStatus::SUCCESS;
    result.token = newToken;
    result.username = username;
    result.role = user->getRole();
    result.expiresAt = expiresAt;
    result.message = "Token refreshed";
    
    return result;
}

// ==================== 权限检查 ====================

AuthorizationResult PermissionManager::checkPermission(const std::string& username,
                                                         Permission permission) {
    UserPtr user = getUser(username);
    if (!user) {
        return AuthorizationResult(false, AuthStatus::USER_NOT_FOUND, "User not found");
    }
    
    if (!user->isActive()) {
        return AuthorizationResult(false, AuthStatus::USER_INACTIVE, "User is inactive");
    }
    
    if (user->hasPermission(permission)) {
        return AuthorizationResult(true, AuthStatus::SUCCESS, "Permission granted");
    }
    
    return AuthorizationResult(false, AuthStatus::INSUFFICIENT_PERMISSION, 
                                "Insufficient permission");
}

AuthorizationResult PermissionManager::checkPermissionByToken(const std::string& token,
                                                                Permission permission) {
    AuthenticationResult authResult = validateToken(token);
    if (!authResult.isSuccess()) {
        return AuthorizationResult(false, authResult.status, authResult.message);
    }
    
    return checkPermission(authResult.username, permission);
}

AuthorizationResult PermissionManager::canPublish(const std::string& token, const std::string& topic) {
    AuthenticationResult authResult = validateToken(token);
    if (!authResult.isSuccess()) {
        return AuthorizationResult(false, authResult.status, authResult.message);
    }
    
    UserPtr user = getUser(authResult.username);
    if (!user) {
        return AuthorizationResult(false, AuthStatus::USER_NOT_FOUND, "User not found");
    }
    
    if (user->canPublish(topic)) {
        return AuthorizationResult(true, AuthStatus::SUCCESS, "Publish allowed");
    }
    
    return AuthorizationResult(false, AuthStatus::INSUFFICIENT_PERMISSION,
                                "Cannot publish to this topic");
}

AuthorizationResult PermissionManager::canConsume(const std::string& token, const std::string& topic) {
    AuthenticationResult authResult = validateToken(token);
    if (!authResult.isSuccess()) {
        return AuthorizationResult(false, authResult.status, authResult.message);
    }
    
    UserPtr user = getUser(authResult.username);
    if (!user) {
        return AuthorizationResult(false, AuthStatus::USER_NOT_FOUND, "User not found");
    }
    
    if (user->canConsume(topic)) {
        return AuthorizationResult(true, AuthStatus::SUCCESS, "Consume allowed");
    }
    
    return AuthorizationResult(false, AuthStatus::INSUFFICIENT_PERMISSION,
                                "Cannot consume from this topic");
}

AuthorizationResult PermissionManager::canManageTopic(const std::string& token, const std::string& topic) {
    // 管理主题需要 TOPIC_CONFIG 权限
    return checkPermissionByToken(token, Permission::TOPIC_CONFIG);
}

AuthorizationResult PermissionManager::isAdmin(const std::string& token) {
    AuthenticationResult authResult = validateToken(token);
    if (!authResult.isSuccess()) {
        return AuthorizationResult(false, authResult.status, authResult.message);
    }
    
    if (authResult.role == UserRole::ADMIN || authResult.role == UserRole::SUPER_ADMIN) {
        return AuthorizationResult(true, AuthStatus::SUCCESS, "Is admin");
    }
    
    return AuthorizationResult(false, AuthStatus::INSUFFICIENT_PERMISSION, "Not an admin");
}

// ==================== 会话管理 ====================

std::shared_ptr<Session> PermissionManager::getSession(const std::string& token) {
    std::lock_guard<std::mutex> lock(m_sessionsMutex);
    
    auto it = m_sessions.find(token);
    if (it != m_sessions.end()) {
        return it->second;
    }
    
    return nullptr;
}

bool PermissionManager::destroySession(const std::string& token) {
    return logout(token);
}

size_t PermissionManager::cleanExpiredSessions() {
    std::lock_guard<std::mutex> lock(m_sessionsMutex);
    
    size_t cleaned = 0;
    std::vector<std::string> expiredTokens;
    
    for (const auto& [token, session] : m_sessions) {
        if (session->isExpired()) {
            expiredTokens.push_back(token);
        }
    }
    
    for (const auto& token : expiredTokens) {
        m_sessions.erase(token);
        cleaned++;
    }
    
    return cleaned;
}

size_t PermissionManager::getActiveSessionCount() const {
    std::lock_guard<std::mutex> lock(m_sessionsMutex);
    return m_sessions.size();
}

// ==================== 默认用户 ====================

void PermissionManager::createDefaultAdmin() {
    // 检查是否已存在admin用户
    if (userExists("admin")) {
        return;
    }
    
    UserConfig config;
    config.username = "admin";
    config.displayName = "Administrator";
    config.email = "admin@localhost";
    config.role = UserRole::SUPER_ADMIN;
    config.isActive = true;
    
    // 创建用户并设置密码
    if (createUser(config)) {
        UserPtr admin = getUser("admin");
        if (admin) {
            admin->setPassword("admin123");
        }
    }
}

void PermissionManager::createDefaultGuest() {
    // 检查是否已存在guest用户
    if (userExists("guest")) {
        return;
    }
    
    UserConfig config;
    config.username = "guest";
    config.displayName = "Guest User";
    config.role = UserRole::GUEST;
    config.isActive = true;
    
    // 创建用户并设置密码
    if (createUser(config)) {
        UserPtr guest = getUser("guest");
        if (guest) {
            guest->setPassword("guest");
        }
    }
}

} // namespace auth
} // namespace mq
