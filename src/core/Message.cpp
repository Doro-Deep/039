/**
 * @file Message.cpp
 * @brief 高性能消息队列系统 - 消息类实现
 * 
 * 本文件实现了Message类的所有方法，包括：
 * - 构造函数
 * - 序列化/反序列化
 * - 消息ID生成
 * 
 * @author High Performance MQ Team
 * @version 1.0
 * @date 2026-04-29
 */

#include "Message.h"
#include <sstream>
#include <iomanip>
#include <random>
#include <chrono>
#include <algorithm>

namespace mq {

// ==================== Message 类实现 ====================

Message::Message() {
    m_header.messageId = generateMessageId();
}

Message::Message(const std::string& topic, const std::string& body, 
                 MessagePriority priority) {
    m_header.messageId = generateMessageId();
    m_header.topic = topic;
    m_header.priority = priority;
    m_body.data = body;
    m_body.size = body.size();
}

Message::Message(const MessageHeader& header, const MessageBody& body)
    : m_header(header), m_body(body) {
    if (m_header.messageId.empty()) {
        m_header.messageId = generateMessageId();
    }
}

std::string Message::generateMessageId() {
    // 生成UUID格式的消息ID
    static std::mt19937_64 gen(
        std::chrono::steady_clock::now().time_since_epoch().count()
    );
    static std::uniform_int_distribution<uint64_t> dis;
    
    uint64_t part1 = dis(gen);
    uint64_t part2 = dis(gen);
    
    std::ostringstream oss;
    oss << std::hex << std::setfill('0')
        << std::setw(16) << part1
        << std::setw(16) << part2;
    
    return oss.str();
}

std::string Message::serialize() const {
    std::ostringstream oss;
    
    // 序列化消息头
    oss << "MESSAGE_ID:" << m_header.messageId << "\n";
    oss << "TOPIC:" << m_header.topic << "\n";
    oss << "PRIORITY:" << static_cast<int>(m_header.priority) << "\n";
    oss << "TIMESTAMP:" << m_header.timestamp << "\n";
    oss << "EXPIRATION:" << m_header.expirationTime << "\n";
    oss << "RETRY_COUNT:" << m_header.retryCount << "\n";
    oss << "MAX_RETRY:" << m_header.maxRetryCount << "\n";
    oss << "STATUS:" << static_cast<int>(m_header.status) << "\n";
    oss << "CORRELATION_ID:" << m_header.correlationId << "\n";
    oss << "REPLY_TO:" << m_header.replyTo << "\n";
    oss << "CONTENT_TYPE:" << m_header.contentType << "\n";
    oss << "CONTENT_ENCODING:" << m_header.contentEncoding << "\n";
    
    // 序列化自定义属性
    oss << "PROPERTIES_COUNT:" << m_header.properties.size() << "\n";
    for (const auto& [key, value] : m_header.properties) {
        oss << "PROP:" << key << "=" << value << "\n";
    }
    
    // 序列化消息体
    oss << "BODY_SIZE:" << m_body.size << "\n";
    oss << "BODY:" << m_body.data << "\n";
    
    return oss.str();
}

Message Message::deserialize(const std::string& data) {
    MessageHeader header;
    MessageBody body;
    std::istringstream iss(data);
    std::string line;
    
    while (std::getline(iss, line)) {
        size_t colonPos = line.find(':');
        if (colonPos == std::string::npos) {
            continue;
        }
        
        std::string key = line.substr(0, colonPos);
        std::string value = line.substr(colonPos + 1);
        
        if (key == "MESSAGE_ID") {
            header.messageId = value;
        } else if (key == "TOPIC") {
            header.topic = value;
        } else if (key == "PRIORITY") {
            header.priority = static_cast<MessagePriority>(std::stoi(value));
        } else if (key == "TIMESTAMP") {
            header.timestamp = std::stoll(value);
        } else if (key == "EXPIRATION") {
            header.expirationTime = std::stoll(value);
        } else if (key == "RETRY_COUNT") {
            header.retryCount = std::stoi(value);
        } else if (key == "MAX_RETRY") {
            header.maxRetryCount = std::stoi(value);
        } else if (key == "STATUS") {
            header.status = static_cast<MessageStatus>(std::stoi(value));
        } else if (key == "CORRELATION_ID") {
            header.correlationId = value;
        } else if (key == "REPLY_TO") {
            header.replyTo = value;
        } else if (key == "CONTENT_TYPE") {
            header.contentType = value;
        } else if (key == "CONTENT_ENCODING") {
            header.contentEncoding = value;
        } else if (key == "PROPERTIES_COUNT") {
            int count = std::stoi(value);
            for (int i = 0; i < count; ++i) {
                if (std::getline(iss, line) && line.substr(0, 5) == "PROP:") {
                    size_t eqPos = line.find('=');
                    if (eqPos != std::string::npos) {
                        std::string propKey = line.substr(5, eqPos - 5);
                        std::string propValue = line.substr(eqPos + 1);
                        header.properties[propKey] = propValue;
                    }
                }
            }
        } else if (key == "BODY_SIZE") {
            body.size = static_cast<size_t>(std::stoull(value));
        } else if (key == "BODY") {
            body.data = value;
        }
    }
    
    return Message(header, body);
}

} // namespace mq
