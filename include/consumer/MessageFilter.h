/**
 * @file MessageFilter.h
 * @brief 高性能消息队列系统 - 消息过滤器定义
 * 
 * 本文件定义了消息过滤系统：
 * - MessageFilter: 消息过滤器基类
 * - PropertyFilter: 基于属性的过滤器
 * - PatternFilter: 基于模式匹配的过滤器
 * - PriorityFilter: 基于优先级的过滤器
 * - CompositeFilter: 复合过滤器
 * - FilterChain: 过滤器链
 * 
 * 消息过滤器用于在消费时筛选感兴趣的消息。
 * 
 * @author High Performance MQ Team
 * @version 1.0
 * @date 2026-04-29
 */

#ifndef MESSAGE_FILTER_H
#define MESSAGE_FILTER_H

#include "Message.h"
#include <string>
#include <vector>
#include <unordered_map>
#include <regex>
#include <memory>
#include <functional>

namespace mq {

// 前向声明
class Consumer;

/**
 * @enum FilterOperator
 * @brief 过滤操作符枚举
 */
enum class FilterOperator : int {
    EQUALS = 0,           ///< 等于
    NOT_EQUALS = 1,        ///< 不等于
    GREATER_THAN = 2,      ///< 大于
    LESS_THAN = 3,         ///< 小于
    GREATER_EQUAL = 4,     ///< 大于等于
    LESS_EQUAL = 5,        ///< 小于等于
    CONTAINS = 6,          ///< 包含
    STARTS_WITH = 7,       ///< 开头
    ENDS_WITH = 8,         ///< 结尾
    MATCHES = 9,           ///< 正则匹配
    EXISTS = 10,            ///< 存在
    NOT_EXISTS = 11         ///< 不存在
};

/**
 * @enum FilterLogic
 * @brief 过滤逻辑枚举
 */
enum class FilterLogic : int {
    AND = 0,      ///< 逻辑与
    OR = 1,        ///< 逻辑或
    NOT = 2        ///< 逻辑非
};

/**
 * @class MessageFilter
 * @brief 消息过滤器基类
 * 
 * 所有消息过滤器都继承此类，实现消息过滤逻辑。
 */
class MessageFilter {
public:
    /**
     * @brief 构造函数
     */
    MessageFilter() = default;
    
    /**
     * @brief 析构函数
     */
    virtual ~MessageFilter() = default;
    
    /**
     * @brief 判断消息是否匹配过滤条件
     * @param message 消息
     * @return true 如果消息匹配；false 否则
     */
    virtual bool matches(ConstMessagePtr message) const = 0;
    
    /**
     * @brief 获取过滤器描述
     * @return 过滤器描述字符串
     */
    virtual std::string toString() const = 0;
    
    /**
     * @brief 逻辑与操作
     * @param other 另一个过滤器
     * @return 复合过滤器
     */
    std::shared_ptr<MessageFilter> operator&&(std::shared_ptr<MessageFilter> other) const;
    
    /**
     * @brief 逻辑或操作
     * @param other 另一个过滤器
     * @return 复合过滤器
     */
    std::shared_ptr<MessageFilter> operator||(std::shared_ptr<MessageFilter> other) const;
    
    /**
     * @brief 逻辑非操作
     * @return 取反的过滤器
     */
    std::shared_ptr<MessageFilter> operator!() const;
};

/**
 * @class PropertyFilter
 * @brief 基于属性的过滤器
 * 
 * 根据消息的自定义属性进行过滤。
 */
class PropertyFilter : public MessageFilter {
public:
    /**
     * @brief 构造函数
     * @param propertyKey 属性键
     * @param op 操作符
     * @param expectedValue 期望值
     */
    PropertyFilter(const std::string& propertyKey, 
                    FilterOperator op, 
                    const std::string& expectedValue);
    
    /**
     * @brief 析构函数
     */
    ~PropertyFilter() override = default;
    
    /**
     * @brief 判断消息是否匹配
     * @param message 消息
     * @return true 如果匹配；false 否则
     */
    bool matches(ConstMessagePtr message) const override;
    
    /**
     * @brief 获取过滤器描述
     * @return 描述字符串
     */
    std::string toString() const override;
    
    /**
     * @brief 获取属性键
     * @return 属性键
     */
    const std::string& getPropertyKey() const { return m_propertyKey; }
    
    /**
     * @brief 获取操作符
     * @return 操作符
     */
    FilterOperator getOperator() const { return m_operator; }
    
    /**
     * @brief 获取期望值
     * @return 期望值
     */
    const std::string& getExpectedValue() const { return m_expectedValue; }

private:
    /**
     * @brief 执行比较
     * @param actualValue 实际值
     * @return true 如果比较通过；false 否则
     */
    bool compare(const std::string& actualValue) const;
    
    std::string m_propertyKey;        ///< 属性键
    FilterOperator m_operator;         ///< 操作符
    std::string m_expectedValue;      ///< 期望值
    std::regex m_regex;               ///< 正则表达式（用于MATCHES操作符）
    bool m_hasRegex{false};            ///< 是否有有效的正则表达式
};

/**
 * @class PriorityFilter
 * @brief 基于优先级的过滤器
 * 
 * 根据消息的优先级进行过滤。
 */
class PriorityFilter : public MessageFilter {
public:
    /**
     * @brief 构造函数
     * @param minPriority 最小优先级
     * @param maxPriority 最大优先级
     */
    PriorityFilter(MessagePriority minPriority, MessagePriority maxPriority);
    
    /**
     * @brief 构造函数（单优先级）
     * @param priority 优先级
     */
    explicit PriorityFilter(MessagePriority priority);
    
    /**
     * @brief 析构函数
     */
    ~PriorityFilter() override = default;
    
    /**
     * @brief 判断消息是否匹配
     * @param message 消息
     * @return true 如果匹配；false 否则
     */
    bool matches(ConstMessagePtr message) const override;
    
    /**
     * @brief 获取过滤器描述
     * @return 描述字符串
     */
    std::string toString() const override;
    
    /**
     * @brief 获取最小优先级
     * @return 最小优先级
     */
    MessagePriority getMinPriority() const { return m_minPriority; }
    
    /**
     * @brief 获取最大优先级
     * @return 最大优先级
     */
    MessagePriority getMaxPriority() const { return m_maxPriority; }

private:
    MessagePriority m_minPriority;    ///< 最小优先级
    MessagePriority m_maxPriority;    ///< 最大优先级
};

/**
 * @class TopicFilter
 * @brief 基于主题的过滤器
 * 
 * 根据消息的主题进行过滤。
 */
class TopicFilter : public MessageFilter {
public:
    /**
     * @brief 构造函数（单个主题）
     * @param topic 主题名称
     * @param usePattern 是否使用模式匹配
     */
    explicit TopicFilter(const std::string& topic, bool usePattern = false);
    
    /**
     * @brief 构造函数（多个主题）
     * @param topics 主题名称列表
     */
    explicit TopicFilter(const std::vector<std::string>& topics);
    
    /**
     * @brief 析构函数
     */
    ~TopicFilter() override = default;
    
    /**
     * @brief 判断消息是否匹配
     * @param message 消息
     * @return true 如果匹配；false 否则
     */
    bool matches(ConstMessagePtr message) const override;
    
    /**
     * @brief 获取过滤器描述
     * @return 描述字符串
     */
    std::string toString() const override;

private:
    std::vector<std::string> m_topics;     ///< 主题列表
    bool m_usePattern{false};               ///< 是否使用模式匹配
    std::vector<std::regex> m_patterns;     ///< 正则模式列表
};

/**
 * @class BodyFilter
 * @brief 基于消息体的过滤器
 * 
 * 根据消息体内容进行过滤。
 */
class BodyFilter : public MessageFilter {
public:
    /**
     * @brief 构造函数
     * @param pattern 匹配模式
     * @param op 操作符
     */
    BodyFilter(const std::string& pattern, FilterOperator op = FilterOperator::CONTAINS);
    
    /**
     * @brief 析构函数
     */
    ~BodyFilter() override = default;
    
    /**
     * @brief 判断消息是否匹配
     * @param message 消息
     * @return true 如果匹配；false 否则
     */
    bool matches(ConstMessagePtr message) const override;
    
    /**
     * @brief 获取过滤器描述
     * @return 描述字符串
     */
    std::string toString() const override;

private:
    std::string m_pattern;            ///< 匹配模式
    FilterOperator m_operator;         ///< 操作符
    std::regex m_regex;               ///< 正则表达式
    bool m_hasRegex{false};            ///< 是否有有效的正则表达式
};

/**
 * @class CompositeFilter
 * @brief 复合过滤器
 * 
 * 将多个过滤器组合使用，支持AND、OR、NOT逻辑。
 */
class CompositeFilter : public MessageFilter {
public:
    /**
     * @brief 构造函数
     * @param logic 逻辑操作
     */
    explicit CompositeFilter(FilterLogic logic = FilterLogic::AND);
    
    /**
     * @brief 析构函数
     */
    ~CompositeFilter() override = default;
    
    /**
     * @brief 添加过滤器
     * @param filter 过滤器
     */
    void addFilter(std::shared_ptr<MessageFilter> filter);
    
    /**
     * @brief 移除过滤器
     * @param filter 过滤器
     */
    void removeFilter(std::shared_ptr<MessageFilter> filter);
    
    /**
     * @brief 清空所有过滤器
     */
    void clear();
    
    /**
     * @brief 判断消息是否匹配
     * @param message 消息
     * @return true 如果匹配；false 否则
     */
    bool matches(ConstMessagePtr message) const override;
    
    /**
     * @brief 获取过滤器描述
     * @return 描述字符串
     */
    std::string toString() const override;
    
    /**
     * @brief 获取过滤器数量
     * @return 过滤器数量
     */
    size_t getFilterCount() const { return m_filters.size(); }
    
    /**
     * @brief 获取逻辑操作
     * @return 逻辑操作
     */
    FilterLogic getLogic() const { return m_logic; }
    
    /**
     * @brief 设置逻辑操作
     * @param logic 逻辑操作
     */
    void setLogic(FilterLogic logic) { m_logic = logic; }

private:
    std::vector<std::shared_ptr<MessageFilter>> m_filters;  ///< 过滤器列表
    FilterLogic m_logic;                                      ///< 逻辑操作
};

/**
 * @class FilterChain
 * @brief 过滤器链
 * 
 * 按顺序执行多个过滤器，消息必须通过所有过滤器才算匹配。
 */
class FilterChain : public MessageFilter {
public:
    /**
     * @brief 构造函数
     */
    FilterChain() = default;
    
    /**
     * @brief 析构函数
     */
    ~FilterChain() override = default;
    
    /**
     * @brief 添加过滤器到链尾
     * @param filter 过滤器
     */
    void addLast(std::shared_ptr<MessageFilter> filter);
    
    /**
     * @brief 添加过滤器到链首
     * @param filter 过滤器
     */
    void addFirst(std::shared_ptr<MessageFilter> filter);
    
    /**
     * @brief 插入过滤器到指定位置
     * @param index 位置索引
     * @param filter 过滤器
     */
    void insert(size_t index, std::shared_ptr<MessageFilter> filter);
    
    /**
     * @brief 移除过滤器
     * @param filter 过滤器
     * @return true 如果移除成功；false 否则
     */
    bool remove(std::shared_ptr<MessageFilter> filter);
    
    /**
     * @brief 清空过滤器链
     */
    void clear();
    
    /**
     * @brief 判断消息是否匹配（通过所有过滤器）
     * @param message 消息
     * @return true 如果匹配；false 否则
     */
    bool matches(ConstMessagePtr message) const override;
    
    /**
     * @brief 获取过滤器描述
     * @return 描述字符串
     */
    std::string toString() const override;
    
    /**
     * @brief 获取过滤器数量
     * @return 过滤器数量
     */
    size_t size() const { return m_filters.size(); }
    
    /**
     * @brief 检查过滤器链是否为空
     * @return true 如果为空；false 否则
     */
    bool isEmpty() const { return m_filters.empty(); }

private:
    std::vector<std::shared_ptr<MessageFilter>> m_filters;  ///< 过滤器列表
};

/**
 * @class LambdaFilter
 * @brief Lambda表达式过滤器
 * 
 * 使用自定义的Lambda表达式作为过滤条件。
 */
class LambdaFilter : public MessageFilter {
public:
    /**
     * @brief 构造函数
     * @param func 过滤函数
     */
    explicit LambdaFilter(std::function<bool(ConstMessagePtr)> func);
    
    /**
     * @brief 析构函数
     */
    ~LambdaFilter() override = default;
    
    /**
     * @brief 判断消息是否匹配
     * @param message 消息
     * @return true 如果匹配；false 否则
     */
    bool matches(ConstMessagePtr message) const override;
    
    /**
     * @brief 获取过滤器描述
     * @return 描述字符串
     */
    std::string toString() const override;

private:
    std::function<bool(ConstMessagePtr)> m_func;  ///< 过滤函数
};

/**
 * @brief 消息过滤器指针类型定义
 */
using MessageFilterPtr = std::shared_ptr<MessageFilter>;

/**
 * @brief 复合过滤器指针类型定义
 */
using CompositeFilterPtr = std::shared_ptr<CompositeFilter>;

/**
 * @brief 过滤器链指针类型定义
 */
using FilterChainPtr = std::shared_ptr<FilterChain>;

} // namespace mq

#endif // MESSAGE_FILTER_H
