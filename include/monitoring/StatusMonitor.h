/**
 * @file StatusMonitor.h
 * @brief 高性能消息队列系统 - 状态监控器定义
 * 
 * 本文件定义了状态监控系统：
 * - StatusMonitor: 状态监控器类
 * - Metric: 指标结构
 * - Alert: 告警结构
 * - SystemStatus: 系统状态枚举
 * 
 * 状态监控系统用于监控系统运行状态、收集指标数据和告警管理。
 * 
 * @author High Performance MQ Team
 * @version 1.0
 * @date 2026-04-29
 */

#ifndef STATUS_MONITOR_H
#define STATUS_MONITOR_H

#include <string>
#include <unordered_map>
#include <vector>
#include <mutex>
#include <memory>
#include <atomic>
#include <chrono>
#include <thread>
#include <condition_variable>
#include <functional>

namespace mq {
namespace monitoring {

/**
 * @enum SystemStatus
 * @brief 系统状态枚举
 */
enum class SystemStatus : int {
    UNKNOWN = 0,        ///< 未知状态
    HEALTHY = 1,        ///< 健康状态
    DEGRADED = 2,       ///< 降级状态
    CRITICAL = 3,       ///< 临界状态
    DOWN = 4            ///< 停机状态
};

/**
 * @enum MetricType
 * @brief 指标类型枚举
 */
enum class MetricType : int {
    COUNTER = 0,        ///< 计数器（单调递增）
    GAUGE = 1,          ///< 仪表（可增可减）
    TIMER = 2,          ///< 计时器
    HISTOGRAM = 3       ///< 直方图
};

/**
 * @enum AlertLevel
 * @brief 告警级别枚举
 */
enum class AlertLevel : int {
    INFO = 0,            ///< 信息
    WARNING = 1,         ///< 警告
    CRITICAL = 2,        ///< 严重
    EMERGENCY = 3        ///< 紧急
};

/**
 * @struct Metric
 * @brief 指标结构
 * 
 * 表示一个可监控的指标。
 */
struct Metric {
    std::string name;                    ///< 指标名称
    MetricType type;                      ///< 指标类型
    std::string description;              ///< 指标描述
    double value;                         ///< 当前值
    double minValue;                      ///< 最小值
    double maxValue;                      ///< 最大值
    double sumValue;                      ///< 累计值
    uint64_t count;                       ///< 计数
    int64_t lastUpdateTime;              ///< 最后更新时间
    std::unordered_map<std::string, std::string> labels;  ///< 标签
    
    /**
     * @brief 默认构造函数
     */
    Metric()
        : type(MetricType::GAUGE)
        , value(0.0)
        , minValue(0.0)
        , maxValue(0.0)
        , sumValue(0.0)
        , count(0)
        , lastUpdateTime(0)
    {}
};

/**
 * @struct Alert
 * @brief 告警结构
 * 
 * 表示一个系统告警。
 */
struct Alert {
    std::string id;                      ///< 告警ID
    AlertLevel level;                    ///< 告警级别
    std::string title;                   ///< 告警标题
    std::string message;                 ///< 告警消息
    std::string source;                  ///< 告警来源
    int64_t createdAt;                   ///< 创建时间
    int64_t resolvedAt;                 ///< 解决时间
    bool isResolved;                      ///< 是否已解决
    std::unordered_map<std::string, std::string> metadata;  ///< 元数据
    
    /**
     * @brief 默认构造函数
     */
    Alert()
        : level(AlertLevel::INFO)
        , createdAt(0)
        , resolvedAt(0)
        , isResolved(false)
    {}
};

/**
 * @struct TopicStats
 * @brief 主题统计结构
 */
struct TopicStats {
    std::string name;                    ///< 主题名称
    uint64_t messageCount;                ///< 消息总数
    uint64_t publishedCount;              ///< 已发布消息数
    uint64_t consumedCount;               ///< 已消费消息数
    int partitionCount;                   ///< 分区数量
    int consumerCount;                    ///< 消费者数量
    int64_t lastPublishTime;             ///< 最后发布时间
    int64_t lastConsumeTime;             ///< 最后消费时间
    double messagesPerSecond;             ///< 每秒消息数
    double bytesPerSecond;               ///< 每秒字节数
};

/**
 * @struct QueueStats
 * @brief 队列统计结构
 */
struct QueueStats {
    std::string name;                    ///< 队列名称
    uint64_t messageCount;                ///< 消息总数
    uint64_t pendingCount;                ///< 待处理消息数
    uint64_t consumedCount;               ///< 已消费消息数
    uint64_t deadLetterCount;            ///< 死信消息数
    int consumerCount;                    ///< 消费者数量
    int64_t oldestMessageAge;            ///< 最老消息年龄（毫秒）
    double averageLatency;               ///< 平均延迟（毫秒）
};

/**
 * @struct SystemStats
 * @brief 系统统计结构
 */
struct SystemStats {
    SystemStatus status;                  ///< 系统状态
    int64_t uptime;                       ///< 运行时间（毫秒）
    int64_t timestamp;                   ///< 统计时间戳
    
    // 消息统计
    uint64_t totalMessages;              ///< 总消息数
    uint64_t totalPublished;             ///< 总发布消息数
    uint64_t totalConsumed;              ///< 总消费消息数
    uint64_t totalDeadLetters;           ///< 总死信消息数
    
    // 资源使用
    uint64_t memoryUsedBytes;            ///< 已使用内存（字节）
    uint64_t memoryMaxBytes;             ///< 最大内存（字节）
    uint64_t diskUsedBytes;              ///< 已使用磁盘（字节）
    uint64_t diskTotalBytes;             ///< 总磁盘（字节）
    
    // 连接统计
    int activeProducers;                 ///< 活跃生产者数
    int activeConsumers;                 ///< 活跃消费者数
    int activeConnections;               ///< 活跃连接数
    
    // 性能指标
    double messagesPerSecond;             ///< 每秒消息数
    double publishLatencyMs;             ///< 发布延迟（毫秒）
    double consumeLatencyMs;             ///< 消费延迟（毫秒）
};

/**
 * @class AlertHandler
 * @brief 告警处理器接口
 */
class AlertHandler {
public:
    virtual ~AlertHandler() = default;
    
    /**
     * @brief 处理告警
     * @param alert 告警
     */
    virtual void handle(const Alert& alert) = 0;
    
    /**
     * @brief 处理告警恢复
     * @param alert 告警
     */
    virtual void handleResolved(const Alert& alert) = 0;
};

/**
 * @class StatusMonitor
 * @brief 状态监控器类
 * 
 * StatusMonitor是系统的监控核心组件，负责：
 * 1. 收集和管理系统指标
 * 2. 监控系统状态
 * 3. 管理告警
 * 4. 提供统计信息
 * 
 * @note StatusMonitor是单例模式。
 */
class StatusMonitor {
public:
    /**
     * @brief 获取单例实例
     * @return StatusMonitor引用
     */
    static StatusMonitor& getInstance();
    
    /**
     * @brief 初始化监控器
     * @return true 如果初始化成功；false 否则
     */
    bool initialize();
    
    /**
     * @brief 关闭监控器
     */
    void shutdown();
    
    /**
     * @brief 启动监控
     */
    void start();
    
    /**
     * @brief 停止监控
     */
    void stop();
    
    // ==================== 指标管理 ====================
    
    /**
     * @brief 注册指标
     * @param name 指标名称
     * @param type 指标类型
     * @param description 描述
     * @return true 如果注册成功；false 否则
     */
    bool registerMetric(const std::string& name, MetricType type,
                         const std::string& description = "");
    
    /**
     * @brief 注销指标
     * @param name 指标名称
     * @return true 如果注销成功；false 否则
     */
    bool unregisterMetric(const std::string& name);
    
    /**
     * @brief 更新指标值
     * @param name 指标名称
     * @param value 新值
     */
    void updateMetric(const std::string& name, double value);
    
    /**
     * @brief 增加计数器值
     * @param name 指标名称
     * @param delta 增量
     */
    void incrementCounter(const std::string& name, double delta = 1.0);
    
    /**
     * @brief 减少计数器值
     * @param name 指标名称
     * @param delta 减量
     */
    void decrementCounter(const std::string& name, double delta = 1.0);
    
    /**
     * @brief 记录计时
     * @param name 指标名称
     * @param durationMs 持续时间（毫秒）
     */
    void recordTimer(const std::string& name, double durationMs);
    
    /**
     * @brief 获取指标
     * @param name 指标名称
     * @return 指标指针，如果不存在则返回nullptr
     */
    std::shared_ptr<Metric> getMetric(const std::string& name);
    
    /**
     * @brief 获取所有指标名称
     * @return 指标名称列表
     */
    std::vector<std::string> getAllMetricNames() const;
    
    // ==================== 告警管理 ====================
    
    /**
     * @brief 触发告警
     * @param level 告警级别
     * @param title 告警标题
     * @param message 告警消息
     * @param source 告警来源
     * @return 告警ID
     */
    std::string triggerAlert(AlertLevel level, const std::string& title,
                               const std::string& message, const std::string& source = "");
    
    /**
     * @brief 解决告警
     * @param alertId 告警ID
     * @param resolutionMessage 解决消息
     * @return true 如果解决成功；false 否则
     */
    bool resolveAlert(const std::string& alertId, const std::string& resolutionMessage = "");
    
    /**
     * @brief 获取活跃告警
     * @return 活跃告警列表
     */
    std::vector<std::shared_ptr<Alert>> getActiveAlerts() const;
    
    /**
     * @brief 获取所有告警
     * @return 所有告警列表
     */
    std::vector<std::shared_ptr<Alert>> getAllAlerts() const;
    
    /**
     * @brief 添加告警处理器
     * @param handler 告警处理器
     */
    void addAlertHandler(std::shared_ptr<AlertHandler> handler);
    
    /**
     * @brief 移除告警处理器
     * @param handler 告警处理器
     */
    void removeAlertHandler(std::shared_ptr<AlertHandler> handler);
    
    // ==================== 统计管理 ====================
    
    /**
     * @brief 更新主题统计
     * @param stats 主题统计
     */
    void updateTopicStats(const TopicStats& stats);
    
    /**
     * @brief 获取主题统计
     * @param topicName 主题名称
     * @return 主题统计指针，如果不存在则返回nullptr
     */
    std::shared_ptr<TopicStats> getTopicStats(const std::string& topicName);
    
    /**
     * @brief 获取所有主题统计
     * @return 主题统计列表
     */
    std::vector<std::shared_ptr<TopicStats>> getAllTopicStats() const;
    
    /**
     * @brief 更新队列统计
     * @param stats 队列统计
     */
    void updateQueueStats(const QueueStats& stats);
    
    /**
     * @brief 获取队列统计
     * @param queueName 队列名称
     * @return 队列统计指针，如果不存在则返回nullptr
     */
    std::shared_ptr<QueueStats> getQueueStats(const std::string& queueName);
    
    /**
     * @brief 获取系统统计
     * @return 系统统计
     */
    SystemStats getSystemStats() const;
    
    /**
     * @brief 设置系统状态
     * @param status 系统状态
     */
    void setSystemStatus(SystemStatus status);
    
    /**
     * @brief 获取系统状态
     * @return 系统状态
     */
    SystemStatus getSystemStatus() const;
    
    // ==================== 便捷方法 ====================
    
    /**
     * @brief 记录消息发布
     * @param topicName 主题名称
     * @param messageSize 消息大小
     * @param latencyMs 发布延迟
     */
    void recordMessagePublish(const std::string& topicName, size_t messageSize, double latencyMs);
    
    /**
     * @brief 记录消息消费
     * @param topicName 主题名称
     * @param messageSize 消息大小
     * @param latencyMs 消费延迟
     */
    void recordMessageConsume(const std::string& topicName, size_t messageSize, double latencyMs);
    
    /**
     * @brief 记录死信消息
     * @param topicName 主题名称
     */
    void recordDeadLetter(const std::string& topicName);
    
    /**
     * @brief 获取系统状态字符串
     * @param status 系统状态
     * @return 状态名称字符串
     */
    static std::string statusToString(SystemStatus status);
    
    /**
     * @brief 获取告警级别字符串
     * @param level 告警级别
     * @return 级别名称字符串
     */
    static std::string alertLevelToString(AlertLevel level);
    
    /**
     * @brief 禁用拷贝构造函数
     */
    StatusMonitor(const StatusMonitor&) = delete;
    
    /**
     * @brief 禁用拷贝赋值运算符
     */
    StatusMonitor& operator=(const StatusMonitor&) = delete;

private:
    /**
     * @brief 构造函数（私有，单例模式）
     */
    StatusMonitor();
    
    /**
     * @brief 析构函数
     */
    ~StatusMonitor();
    
    /**
     * @brief 监控线程函数
     */
    void monitoringThread();
    
    /**
     * @brief 生成告警ID
     * @return 告警ID
     */
    std::string generateAlertId();
    
    std::unordered_map<std::string, std::shared_ptr<Metric>> m_metrics;  ///< 指标映射
    std::unordered_map<std::string, std::shared_ptr<Alert>> m_alerts;     ///< 告警映射
    std::unordered_map<std::string, std::shared_ptr<TopicStats>> m_topicStats;  ///< 主题统计
    std::unordered_map<std::string, std::shared_ptr<QueueStats>> m_queueStats;  ///< 队列统计
    
    std::vector<std::shared_ptr<AlertHandler>> m_alertHandlers;  ///< 告警处理器列表
    
    SystemStats m_systemStats;                    ///< 系统统计
    int64_t m_startTime;                          ///< 启动时间
    
    std::atomic<bool> m_isInitialized{false};     ///< 是否已初始化
    std::atomic<bool> m_isRunning{false};         ///< 是否正在运行
    
    std::unique_ptr<std::thread> m_monitorThread;  ///< 监控线程
    std::condition_variable m_monitorCond;         ///< 监控条件变量
    std::mutex m_monitorMutex;                      ///< 监控互斥锁
    
    mutable std::mutex m_metricsMutex;             ///< 指标互斥锁
    mutable std::mutex m_alertsMutex;              ///< 告警互斥锁
    mutable std::mutex m_statsMutex;               ///< 统计互斥锁
};

} // namespace monitoring
} // namespace mq

#endif // STATUS_MONITOR_H
