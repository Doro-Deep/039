/**
 * @file MessageFilter.cpp
 * @brief 高性能消息队列系统 - 消息过滤器实现
 * 
 * 本文件实现了MessageFilter及其子类的核心方法。
 * 
 * @author High Performance MQ Team
 * @version 1.0
 * @date 2026-04-29
 */

#include "MessageFilter.h"
#include <sstream>
#include <stdexcept>

namespace mq {

// ==================== MessageFilter 实现 ====================

std::shared_ptr<MessageFilter> MessageFilter::operator&&(std::shared_ptr<MessageFilter> other) const {
    auto composite = std::make_shared<CompositeFilter>(FilterLogic::AND);
    composite->addFilter(std::const_pointer_cast<MessageFilter>(shared_from_this()));
    composite->addFilter(other);
    return composite;
}

std::shared_ptr<MessageFilter> MessageFilter::operator||(std::shared_ptr<MessageFilter> other) const {
    auto composite = std::make_shared<CompositeFilter>(FilterLogic::OR);
    composite->addFilter(std::const_pointer_cast<MessageFilter>(shared_from_this()));
    composite->addFilter(other);
    return composite;
}

std::shared_ptr<MessageFilter> MessageFilter::operator!() const {
    auto composite = std::make_shared<CompositeFilter>(FilterLogic::NOT);
    composite->addFilter(std::const_pointer_cast<MessageFilter>(shared_from_this()));
    return composite;
}

// ==================== PropertyFilter 实现 ====================

PropertyFilter::PropertyFilter(const std::string& propertyKey,
                                FilterOperator op,
                                const std::string& expectedValue)
    : m_propertyKey(propertyKey)
    , m_operator(op)
    , m_expectedValue(expectedValue) {
    
    // 如果是MATCHES操作符，预编译正则表达式
    if (op == FilterOperator::MATCHES) {
        try {
            m_regex = std::regex(expectedValue);
            m_hasRegex = true;
        } catch (const std::regex_error&) {
            m_hasRegex = false;
        }
    }
}

bool PropertyFilter::compare(const std::string& actualValue) const {
    switch (m_operator) {
        case FilterOperator::EQUALS:
            return actualValue == m_expectedValue;
            
        case FilterOperator::NOT_EQUALS:
            return actualValue != m_expectedValue;
            
        case FilterOperator::CONTAINS:
            return actualValue.find(m_expectedValue) != std::string::npos;
            
        case FilterOperator::STARTS_WITH:
            return actualValue.size() >= m_expectedValue.size() &&
                   actualValue.substr(0, m_expectedValue.size()) == m_expectedValue;
            
        case FilterOperator::ENDS_WITH:
            return actualValue.size() >= m_expectedValue.size() &&
                   actualValue.substr(actualValue.size() - m_expectedValue.size()) == m_expectedValue;
            
        case FilterOperator::MATCHES:
            if (!m_hasRegex) {
                return false;
            }
            return std::regex_match(actualValue, m_regex);
            
        case FilterOperator::GREATER_THAN:
        case FilterOperator::LESS_THAN:
        case FilterOperator::GREATER_EQUAL:
        case FilterOperator::LESS_EQUAL: {
            // 尝试数值比较
            try {
                double actual = std::stod(actualValue);
                double expected = std::stod(m_expectedValue);
                
                switch (m_operator) {
                    case FilterOperator::GREATER_THAN:
                        return actual > expected;
                    case FilterOperator::LESS_THAN:
                        return actual < expected;
                    case FilterOperator::GREATER_EQUAL:
                        return actual >= expected;
                    case FilterOperator::LESS_EQUAL:
                        return actual <= expected;
                    default:
                        return false;
                }
            } catch (...) {
                // 数值转换失败，使用字符串比较
                switch (m_operator) {
                    case FilterOperator::GREATER_THAN:
                        return actualValue > m_expectedValue;
                    case FilterOperator::LESS_THAN:
                        return actualValue < m_expectedValue;
                    case FilterOperator::GREATER_EQUAL:
                        return actualValue >= m_expectedValue;
                    case FilterOperator::LESS_EQUAL:
                        return actualValue <= m_expectedValue;
                    default:
                        return false;
                }
            }
        }
            
        case FilterOperator::EXISTS:
            return !actualValue.empty();
            
        case FilterOperator::NOT_EXISTS:
            return actualValue.empty();
            
        default:
            return false;
    }
}

bool PropertyFilter::matches(ConstMessagePtr message) const {
    if (!message) {
        return false;
    }
    
    std::string actualValue = message->getProperty(m_propertyKey);
    return compare(actualValue);
}

std::string PropertyFilter::toString() const {
    std::ostringstream oss;
    oss << "PropertyFilter{key=" << m_propertyKey << ", op=";
    
    switch (m_operator) {
        case FilterOperator::EQUALS: oss << "EQUALS"; break;
        case FilterOperator::NOT_EQUALS: oss << "NOT_EQUALS"; break;
        case FilterOperator::GREATER_THAN: oss << "GREATER_THAN"; break;
        case FilterOperator::LESS_THAN: oss << "LESS_THAN"; break;
        case FilterOperator::GREATER_EQUAL: oss << "GREATER_EQUAL"; break;
        case FilterOperator::LESS_EQUAL: oss << "LESS_EQUAL"; break;
        case FilterOperator::CONTAINS: oss << "CONTAINS"; break;
        case FilterOperator::STARTS_WITH: oss << "STARTS_WITH"; break;
        case FilterOperator::ENDS_WITH: oss << "ENDS_WITH"; break;
        case FilterOperator::MATCHES: oss << "MATCHES"; break;
        case FilterOperator::EXISTS: oss << "EXISTS"; break;
        case FilterOperator::NOT_EXISTS: oss << "NOT_EXISTS"; break;
        default: oss << "UNKNOWN"; break;
    }
    
    oss << ", value=" << m_expectedValue << "}";
    return oss.str();
}

// ==================== PriorityFilter 实现 ====================

PriorityFilter::PriorityFilter(MessagePriority minPriority, MessagePriority maxPriority)
    : m_minPriority(minPriority)
    , m_maxPriority(maxPriority) {
}

PriorityFilter::PriorityFilter(MessagePriority priority)
    : m_minPriority(priority)
    , m_maxPriority(priority) {
}

bool PriorityFilter::matches(ConstMessagePtr message) const {
    if (!message) {
        return false;
    }
    
    MessagePriority priority = message->getPriority();
    return priority >= m_minPriority && priority <= m_maxPriority;
}

std::string PriorityFilter::toString() const {
    std::ostringstream oss;
    oss << "PriorityFilter{min=" << static_cast<int>(m_minPriority)
        << ", max=" << static_cast<int>(m_maxPriority) << "}";
    return oss.str();
}

// ==================== TopicFilter 实现 ====================

TopicFilter::TopicFilter(const std::string& topic, bool usePattern)
    : m_usePattern(usePattern) {
    m_topics.push_back(topic);
    
    if (usePattern) {
        try {
            m_patterns.emplace_back(topic);
        } catch (...) {
            // 正则表达式无效
        }
    }
}

TopicFilter::TopicFilter(const std::vector<std::string>& topics)
    : m_topics(topics)
    , m_usePattern(false) {
}

bool TopicFilter::matches(ConstMessagePtr message) const {
    if (!message) {
        return false;
    }
    
    const std::string& topic = message->getTopic();
    
    if (m_usePattern) {
        for (const auto& pattern : m_patterns) {
            if (std::regex_match(topic, pattern)) {
                return true;
            }
        }
        return false;
    } else {
        for (const auto& t : m_topics) {
            if (t == topic) {
                return true;
            }
        }
        return false;
    }
}

std::string TopicFilter::toString() const {
    std::ostringstream oss;
    oss << "TopicFilter{topics=[";
    for (size_t i = 0; i < m_topics.size(); ++i) {
        if (i > 0) oss << ", ";
        oss << m_topics[i];
    }
    oss << "], usePattern=" << (m_usePattern ? "true" : "false") << "}";
    return oss.str();
}

// ==================== BodyFilter 实现 ====================

BodyFilter::BodyFilter(const std::string& pattern, FilterOperator op)
    : m_pattern(pattern)
    , m_operator(op) {
    
    if (op == FilterOperator::MATCHES) {
        try {
            m_regex = std::regex(pattern);
            m_hasRegex = true;
        } catch (const std::regex_error&) {
            m_hasRegex = false;
        }
    }
}

bool BodyFilter::matches(ConstMessagePtr message) const {
    if (!message) {
        return false;
    }
    
    const std::string& body = message->getBody();
    
    switch (m_operator) {
        case FilterOperator::CONTAINS:
            return body.find(m_pattern) != std::string::npos;
            
        case FilterOperator::STARTS_WITH:
            return body.size() >= m_pattern.size() &&
                   body.substr(0, m_pattern.size()) == m_pattern;
            
        case FilterOperator::ENDS_WITH:
            return body.size() >= m_pattern.size() &&
                   body.substr(body.size() - m_pattern.size()) == m_pattern;
            
        case FilterOperator::EQUALS:
            return body == m_pattern;
            
        case FilterOperator::NOT_EQUALS:
            return body != m_pattern;
            
        case FilterOperator::MATCHES:
            if (!m_hasRegex) {
                return false;
            }
            return std::regex_match(body, m_regex);
            
        default:
            return false;
    }
}

std::string BodyFilter::toString() const {
    std::ostringstream oss;
    oss << "BodyFilter{pattern=" << m_pattern << ", op=";
    
    switch (m_operator) {
        case FilterOperator::CONTAINS: oss << "CONTAINS"; break;
        case FilterOperator::STARTS_WITH: oss << "STARTS_WITH"; break;
        case FilterOperator::ENDS_WITH: oss << "ENDS_WITH"; break;
        case FilterOperator::EQUALS: oss << "EQUALS"; break;
        case FilterOperator::NOT_EQUALS: oss << "NOT_EQUALS"; break;
        case FilterOperator::MATCHES: oss << "MATCHES"; break;
        default: oss << "UNKNOWN"; break;
    }
    
    oss << "}";
    return oss.str();
}

// ==================== CompositeFilter 实现 ====================

CompositeFilter::CompositeFilter(FilterLogic logic)
    : m_logic(logic) {
}

void CompositeFilter::addFilter(std::shared_ptr<MessageFilter> filter) {
    if (filter) {
        m_filters.push_back(filter);
    }
}

void CompositeFilter::removeFilter(std::shared_ptr<MessageFilter> filter) {
    auto it = std::remove(m_filters.begin(), m_filters.end(), filter);
    m_filters.erase(it, m_filters.end());
}

void CompositeFilter::clear() {
    m_filters.clear();
}

bool CompositeFilter::matches(ConstMessagePtr message) const {
    if (m_filters.empty()) {
        return true;  // 没有过滤器，默认匹配
    }
    
    switch (m_logic) {
        case FilterLogic::AND:
            for (const auto& filter : m_filters) {
                if (!filter->matches(message)) {
                    return false;
                }
            }
            return true;
            
        case FilterLogic::OR:
            for (const auto& filter : m_filters) {
                if (filter->matches(message)) {
                    return true;
                }
            }
            return false;
            
        case FilterLogic::NOT:
            if (!m_filters.empty()) {
                return !m_filters[0]->matches(message);
            }
            return true;
            
        default:
            return false;
    }
}

std::string CompositeFilter::toString() const {
    std::ostringstream oss;
    oss << "CompositeFilter{logic=";
    
    switch (m_logic) {
        case FilterLogic::AND: oss << "AND"; break;
        case FilterLogic::OR: oss << "OR"; break;
        case FilterLogic::NOT: oss << "NOT"; break;
        default: oss << "UNKNOWN"; break;
    }
    
    oss << ", filters=[";
    for (size_t i = 0; i < m_filters.size(); ++i) {
        if (i > 0) oss << ", ";
        oss << m_filters[i]->toString();
    }
    oss << "]}";
    return oss.str();
}

// ==================== FilterChain 实现 ====================

void FilterChain::addLast(std::shared_ptr<MessageFilter> filter) {
    if (filter) {
        m_filters.push_back(filter);
    }
}

void FilterChain::addFirst(std::shared_ptr<MessageFilter> filter) {
    if (filter) {
        m_filters.insert(m_filters.begin(), filter);
    }
}

void FilterChain::insert(size_t index, std::shared_ptr<MessageFilter> filter) {
    if (filter && index <= m_filters.size()) {
        m_filters.insert(m_filters.begin() + index, filter);
    }
}

bool FilterChain::remove(std::shared_ptr<MessageFilter> filter) {
    auto it = std::remove(m_filters.begin(), m_filters.end(), filter);
    if (it != m_filters.end()) {
        m_filters.erase(it, m_filters.end());
        return true;
    }
    return false;
}

void FilterChain::clear() {
    m_filters.clear();
}

bool FilterChain::matches(ConstMessagePtr message) const {
    // 过滤器链：所有过滤器都必须匹配
    for (const auto& filter : m_filters) {
        if (!filter->matches(message)) {
            return false;
        }
    }
    return true;
}

std::string FilterChain::toString() const {
    std::ostringstream oss;
    oss << "FilterChain{filters=[";
    for (size_t i = 0; i < m_filters.size(); ++i) {
        if (i > 0) oss << " -> ";
        oss << m_filters[i]->toString();
    }
    oss << "]}";
    return oss.str();
}

// ==================== LambdaFilter 实现 ====================

LambdaFilter::LambdaFilter(std::function<bool(ConstMessagePtr)> func)
    : m_func(std::move(func)) {
}

bool LambdaFilter::matches(ConstMessagePtr message) const {
    if (m_func) {
        return m_func(message);
    }
    return true;  // 默认匹配
}

std::string LambdaFilter::toString() const {
    return "LambdaFilter{}";
}

} // namespace mq
