/**
 * @file StatusMonitor.cpp
 * @brief 高性能消息队列系统 - 状态监控器实现
 * 
 * 本文件实现了StatusMonitor类的核心方法。
 * 
 * @author High Performance MQ Team
 * @version 1.0
 * @date 2026-04-29
 */

#include "StatusMonitor.h"
#include <sstream>
#include <iomanip>
#include <random>
#include <chrono>

namespace mq {
namespace monitoring {

// ==================== StatusMonitor 实现 ====================

StatusMonitor::StatusMonitor()
    : m_startTime(0)
    , m_isInitialized(false)
    , m_isRunning(false) {
}

StatusMonitor::~StatusMonitor() {
    shutdown();
}

StatusMonitor& StatusMonitor::getInstance() {
    static StatusMonitor instance;
    return instance;
}

bool StatusMonitor::initialize() {
    if (m_isInitialized.load()) {
        return true;
    }
    
    // 初始化系统统计
    m_startTime = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()
    ).count();
    
    m_systemStats.status = SystemStatus::HEALTHY;
    m_systemStats.uptime = 0;
    m_systemStats.timestamp = m_startTime;
    m_systemStats.totalMessages = 0;
    m_systemStats.totalPublished = 0;
    m_systemStats.totalConsumed = 0;
    m_systemStats.totalDeadLetters = 0;
    m_systemStats.memoryUsedBytes = 0;
    m_systemStats.memoryMaxBytes = 1LL * 1024 * 1024 * 1024;  // 1GB
    m_systemStats.diskUsedBytes = 0;
    m_systemStats.diskTotalBytes = 100LL * 1024 * 1024 * 1024;  // 100GB
    m_systemStats.activeProducers = 0;
    m_systemStats.activeConsumers = 0;
    m_systemStats.activeConnections = 0;
    m_systemStats.messagesPerSecond = 0.0;
    m_systemStats.publishLatencyMs = 0.0;
    m_systemStats.consumeLatencyMs = 0.0;
    
    // 注册默认指标
    registerMetric("messages.total", MetricType::GAUGE, "Total messages");
    registerMetric("messages.published", MetricType::COUNTER, "Published messages");
    registerMetric("messages.consumed", MetricType::COUNTER, "Consumed messages");
    registerMetric("messages.dead_letter", MetricType::COUNTER, "Dead letter messages");
    registerMetric("latency.publish", MetricType::TIMER, "Publish latency");
    registerMetric("latency.consume", MetricType::TIMER, "Consume latency");
    registerMetric("connections.active", MetricType::GAUGE, "Active connections");
    registerMetric("consumers.active", MetricType::GAUGE, "Active consumers");
    registerMetric("producers.active", MetricType::GAUGE, "Active producers");
    
    m_isInitialized.store(true);
    
    return true;
}

void StatusMonitor::shutdown() {
    if (!m_isInitialized.load()) {
        return;
    }
    
    stop();
    
    m_isInitialized.store(false);
}

void StatusMonitor::start() {
    if (m_isRunning.load()) {
        return;
    }
    
    m_isRunning.store(true);
    m_monitorThread = std::make_unique<std::thread>(&StatusMonitor::monitoringThread, this);
}

void StatusMonitor::stop() {
    if (!m_isRunning.load()) {
        return;
    }
    
    m_isRunning.store(false);
    m_monitorCond.notify_all();
    
    if (m_monitorThread && m_monitorThread->joinable()) {
        m_monitorThread->join();
    }
    m_monitorThread.reset();
}

void StatusMonitor::monitoringThread() {
    while (m_isRunning.load()) {
        std::unique_lock<std::mutex> lock(m_monitorMutex);
        
        // 等待1秒或被通知停止
        m_monitorCond.wait_for(lock, std::chrono::seconds(1), [this]() {
            return !m_isRunning.load();
        });
        
        if (!m_isRunning.load()) {
            break;
        }
        
        // 更新系统统计
        int64_t now = std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch()
        ).count();
        
        m_systemStats.timestamp = now;
        m_systemStats.uptime = now - m_startTime;
        
        // 这里可以添加更多定期更新的统计
    }
}

// ==================== 指标管理 ====================

bool StatusMonitor::registerMetric(const std::string& name, MetricType type,
                                     const std::string& description) {
    std::lock_guard<std::mutex> lock(m_metricsMutex);
    
    // 检查是否已存在
    if (m_metrics.find(name) != m_metrics.end()) {
        return false;
    }
    
    auto metric = std::make_shared<Metric>();
    metric->name = name;
    metric->type = type;
    metric->description = description;
    metric->value = 0.0;
    metric->minValue = 0.0;
    metric->maxValue = 0.0;
    metric->sumValue = 0.0;
    metric->count = 0;
    metric->lastUpdateTime = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()
    ).count();
    
    m_metrics[name] = metric;
    
    return true;
}

bool StatusMonitor::unregisterMetric(const std::string& name) {
    std::lock_guard<std::mutex> lock(m_metricsMutex);
    
    auto it = m_metrics.find(name);
    if (it == m_metrics.end()) {
        return false;
    }
    
    m_metrics.erase(it);
    return true;
}

void StatusMonitor::updateMetric(const std::string& name, double value) {
    std::lock_guard<std::mutex> lock(m_metricsMutex);
    
    auto it = m_metrics.find(name);
    if (it == m_metrics.end()) {
        return;
    }
    
    auto& metric = it->second;
    metric->value = value;
    metric->lastUpdateTime = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()
    ).count();
    
    // 更新统计
    if (metric->count == 0) {
        metric->minValue = value;
        metric->maxValue = value;
    } else {
        metric->minValue = std::min(metric->minValue, value);
        metric->maxValue = std::max(metric->maxValue, value);
    }
    metric->sumValue += value;
    metric->count++;
}

void StatusMonitor::incrementCounter(const std::string& name, double delta) {
    std::lock_guard<std::mutex> lock(m_metricsMutex);
    
    auto it = m_metrics.find(name);
    if (it == m_metrics.end()) {
        return;
    }
    
    auto& metric = it->second;
    if (metric->type != MetricType::COUNTER) {
        return;
    }
    
    metric->value += delta;
    metric->sumValue += delta;
    metric->count++;
    metric->lastUpdateTime = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()
    ).count();
}

void StatusMonitor::decrementCounter(const std::string& name, double delta) {
    incrementCounter(name, -delta);
}

void StatusMonitor::recordTimer(const std::string& name, double durationMs) {
    std::lock_guard<std::mutex> lock(m_metricsMutex);
    
    auto it = m_metrics.find(name);
    if (it == m_metrics.end()) {
        return;
    }
    
    auto& metric = it->second;
    if (metric->type != MetricType::TIMER && metric->type != MetricType::HISTOGRAM) {
        return;
    }
    
    metric->value = durationMs;
    metric->sumValue += durationMs;
    metric->count++;
    
    if (metric->count == 1) {
        metric->minValue = durationMs;
        metric->maxValue = durationMs;
    } else {
        metric->minValue = std::min(metric->minValue, durationMs);
        metric->maxValue = std::max(metric->maxValue, durationMs);
    }
    
    metric->lastUpdateTime = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()
    ).count();
}

std::shared_ptr<Metric> StatusMonitor::getMetric(const std::string& name) {
    std::lock_guard<std::mutex> lock(m_metricsMutex);
    
    auto it = m_metrics.find(name);
    if (it != m_metrics.end()) {
        return it->second;
    }
    
    return nullptr;
}

std::vector<std::string> StatusMonitor::getAllMetricNames() const {
    std::lock_guard<std::mutex> lock(m_metricsMutex);
    
    std::vector<std::string> names;
    names.reserve(m_metrics.size());
    
    for (const auto& [name, metric] : m_metrics) {
        names.push_back(name);
    }
    
    return names;
}

// ==================== 告警管理 ====================

std::string StatusMonitor::generateAlertId() {
    static std::mt19937_64 gen(
        std::chrono::steady_clock::now().time_since_epoch().count()
    );
    static std::uniform_int_distribution<uint64_t> dis;
    
    uint64_t part1 = dis(gen);
    uint64_t part2 = dis(gen);
    
    std::ostringstream oss;
    oss << "alert_" << std::hex << part1 << "_" << part2;
    return oss.str();
}

std::string StatusMonitor::triggerAlert(AlertLevel level, const std::string& title,
                                           const std::string& message, const std::string& source) {
    std::lock_guard<std::mutex> lock(m_alertsMutex);
    
    auto alert = std::make_shared<Alert>();
    alert->id = generateAlertId();
    alert->level = level;
    alert->title = title;
    alert->message = message;
    alert->source = source;
    alert->createdAt = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()
    ).count();
    alert->isResolved = false;
    
    m_alerts[alert->id] = alert;
    
    // 通知所有告警处理器
    for (const auto& handler : m_alertHandlers) {
        handler->handle(*alert);
    }
    
    // 更新系统状态
    if (level >= AlertLevel::CRITICAL) {
        setSystemStatus(SystemStatus::CRITICAL);
    } else if (level >= AlertLevel::WARNING) {
        setSystemStatus(SystemStatus::DEGRADED);
    }
    
    return alert->id;
}

bool StatusMonitor::resolveAlert(const std::string& alertId, const std::string& resolutionMessage) {
    std::lock_guard<std::mutex> lock(m_alertsMutex);
    
    auto it = m_alerts.find(alertId);
    if (it == m_alerts.end()) {
        return false;
    }
    
    auto& alert = it->second;
    alert->isResolved = true;
    alert->resolvedAt = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()
    ).count();
    
    // 通知所有告警处理器
    for (const auto& handler : m_alertHandlers) {
        handler->handleResolved(*alert);
    }
    
    // 检查是否还有活跃的严重告警
    bool hasCritical = false;
    bool hasWarning = false;
    
    for (const auto& [id, a] : m_alerts) {
        if (!a->isResolved) {
            if (a->level >= AlertLevel::CRITICAL) {
                hasCritical = true;
                break;
            } else if (a->level >= AlertLevel::WARNING) {
                hasWarning = true;
            }
        }
    }
    
    if (hasCritical) {
        setSystemStatus(SystemStatus::CRITICAL);
    } else if (hasWarning) {
        setSystemStatus(SystemStatus::DEGRADED);
    } else {
        setSystemStatus(SystemStatus::HEALTHY);
    }
    
    return true;
}

std::vector<std::shared_ptr<Alert>> StatusMonitor::getActiveAlerts() const {
    std::lock_guard<std::mutex> lock(m_alertsMutex);
    
    std::vector<std::shared_ptr<Alert>> activeAlerts;
    
    for (const auto& [id, alert] : m_alerts) {
        if (!alert->isResolved) {
            activeAlerts.push_back(alert);
        }
    }
    
    return activeAlerts;
}

std::vector<std::shared_ptr<Alert>> StatusMonitor::getAllAlerts() const {
    std::lock_guard<std::mutex> lock(m_alertsMutex);
    
    std::vector<std::shared_ptr<Alert>> allAlerts;
    allAlerts.reserve(m_alerts.size());
    
    for (const auto& [id, alert] : m_alerts) {
        allAlerts.push_back(alert);
    }
    
    return allAlerts;
}

void StatusMonitor::addAlertHandler(std::shared_ptr<AlertHandler> handler) {
    if (handler) {
        m_alertHandlers.push_back(handler);
    }
}

void StatusMonitor::removeAlertHandler(std::shared_ptr<AlertHandler> handler) {
    auto it = std::remove(m_alertHandlers.begin(), m_alertHandlers.end(), handler);
    m_alertHandlers.erase(it, m_alertHandlers.end());
}

// ==================== 统计管理 ====================

void StatusMonitor::updateTopicStats(const TopicStats& stats) {
    std::lock_guard<std::mutex> lock(m_statsMutex);
    
    m_topicStats[stats.name] = std::make_shared<TopicStats>(stats);
}

std::shared_ptr<TopicStats> StatusMonitor::getTopicStats(const std::string& topicName) {
    std::lock_guard<std::mutex> lock(m_statsMutex);
    
    auto it = m_topicStats.find(topicName);
    if (it != m_topicStats.end()) {
        return it->second;
    }
    
    return nullptr;
}

std::vector<std::shared_ptr<TopicStats>> StatusMonitor::getAllTopicStats() const {
    std::lock_guard<std::mutex> lock(m_statsMutex);
    
    std::vector<std::shared_ptr<TopicStats>> statsList;
    statsList.reserve(m_topicStats.size());
    
    for (const auto& [name, stats] : m_topicStats) {
        statsList.push_back(stats);
    }
    
    return statsList;
}

void StatusMonitor::updateQueueStats(const QueueStats& stats) {
    std::lock_guard<std::mutex> lock(m_statsMutex);
    
    m_queueStats[stats.name] = std::make_shared<QueueStats>(stats);
}

std::shared_ptr<QueueStats> StatusMonitor::getQueueStats(const std::string& queueName) {
    std::lock_guard<std::mutex> lock(m_statsMutex);
    
    auto it = m_queueStats.find(queueName);
    if (it != m_queueStats.end()) {
        return it->second;
    }
    
    return nullptr;
}

SystemStats StatusMonitor::getSystemStats() const {
    std::lock_guard<std::mutex> lock(m_statsMutex);
    
    SystemStats stats = m_systemStats;
    stats.timestamp = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()
    ).count();
    stats.uptime = stats.timestamp - m_startTime;
    
    return stats;
}

void StatusMonitor::setSystemStatus(SystemStatus status) {
    std::lock_guard<std::mutex> lock(m_statsMutex);
    m_systemStats.status = status;
}

SystemStatus StatusMonitor::getSystemStatus() const {
    std::lock_guard<std::mutex> lock(m_statsMutex);
    return m_systemStats.status;
}

// ==================== 便捷方法 ====================

void StatusMonitor::recordMessagePublish(const std::string& topicName, size_t messageSize, double latencyMs) {
    incrementCounter("messages.published", 1.0);
    recordTimer("latency.publish", latencyMs);
    
    // 更新系统统计
    std::lock_guard<std::mutex> lock(m_statsMutex);
    m_systemStats.totalPublished++;
    m_systemStats.messagesPerSecond = 
        static_cast<double>(m_systemStats.totalPublished) / 
        (static_cast<double>(m_systemStats.uptime) / 1000.0 + 1.0);
}

void StatusMonitor::recordMessageConsume(const std::string& topicName, size_t messageSize, double latencyMs) {
    incrementCounter("messages.consumed", 1.0);
    recordTimer("latency.consume", latencyMs);
    
    // 更新系统统计
    std::lock_guard<std::mutex> lock(m_statsMutex);
    m_systemStats.totalConsumed++;
}

void StatusMonitor::recordDeadLetter(const std::string& topicName) {
    incrementCounter("messages.dead_letter", 1.0);
    
    // 更新系统统计
    std::lock_guard<std::mutex> lock(m_statsMutex);
    m_systemStats.totalDeadLetters++;
}

std::string StatusMonitor::statusToString(SystemStatus status) {
    switch (status) {
        case SystemStatus::HEALTHY: return "HEALTHY";
        case SystemStatus::DEGRADED: return "DEGRADED";
        case SystemStatus::CRITICAL: return "CRITICAL";
        case SystemStatus::DOWN: return "DOWN";
        case SystemStatus::UNKNOWN:
        default: return "UNKNOWN";
    }
}

std::string StatusMonitor::alertLevelToString(AlertLevel level) {
    switch (level) {
        case AlertLevel::INFO: return "INFO";
        case AlertLevel::WARNING: return "WARNING";
        case AlertLevel::CRITICAL: return "CRITICAL";
        case AlertLevel::EMERGENCY: return "EMERGENCY";
        default: return "UNKNOWN";
    }
}

} // namespace monitoring
} // namespace mq
