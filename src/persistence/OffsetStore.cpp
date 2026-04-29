/**
 * @file OffsetStore.cpp
 * @brief 高性能消息队列系统 - 偏移量存储实现
 * 
 * 本文件实现了偏移量存储系统：
 * - OffsetEntry: 偏移量条目的序列化/反序列化
 * - MemoryOffsetStore: 内存偏移量存储实现
 * - FileOffsetStore: 文件持久化偏移量存储实现
 * 
 * @author High Performance MQ Team
 * @version 1.0
 * @date 2026-04-29
 */

#include "OffsetStore.h"
#include <sstream>
#include <iomanip>
#include <algorithm>
#include <filesystem>
#include <chrono>
#include <cstring>

namespace mq {

// ==================== OffsetEntry 实现 ====================

std::string OffsetEntry::serialize() const {
    std::ostringstream oss;
    oss << groupId << "|" 
        << topic << "|" 
        << partition << "|" 
        << offset << "|" 
        << commitTimestamp << "|" 
        << expireTimestamp << "|"
        << metadata;
    return oss.str();
}

bool OffsetEntry::deserialize(const std::string& data, OffsetEntry& entry) {
    std::vector<std::string> parts;
    std::istringstream iss(data);
    std::string part;
    
    while (std::getline(iss, part, '|')) {
        parts.push_back(part);
    }
    
    if (parts.size() < 6) {
        return false;
    }
    
    try {
        entry.groupId = parts[0];
        entry.topic = parts[1];
        entry.partition = std::stoi(parts[2]);
        entry.offset = std::stoll(parts[3]);
        entry.commitTimestamp = std::stoll(parts[4]);
        entry.expireTimestamp = std::stoll(parts[5]);
        if (parts.size() > 6) {
            entry.metadata = parts[6];
        }
        return true;
    } catch (const std::exception&) {
        return false;
    }
}

// ==================== OffsetStore 实现 ====================

size_t OffsetStore::commitBatch(const std::vector<OffsetEntry>& entries) {
    size_t successCount = 0;
    for (const auto& entry : entries) {
        if (commitOffset(entry.groupId, entry.topic, entry.partition, 
                         entry.offset, entry.metadata)) {
            successCount++;
        }
    }
    return successCount;
}

// ==================== MemoryOffsetStore 实现 ====================

MemoryOffsetStore::MemoryOffsetStore() = default;

MemoryOffsetStore::~MemoryOffsetStore() {
    shutdown();
}

bool MemoryOffsetStore::initialize() {
    if (m_isInitialized.load()) {
        return true;
    }
    m_isInitialized.store(true);
    return true;
}

void MemoryOffsetStore::shutdown() {
    std::lock_guard<std::mutex> lock(m_mutex);
    m_offsets.clear();
    m_isInitialized.store(false);
}

int64_t MemoryOffsetStore::getOffset(const std::string& groupId,
                                       const std::string& topic,
                                       int partition) {
    auto entry = getOffsetEntry(groupId, topic, partition);
    if (entry) {
        return entry->offset;
    }
    return -1;
}

std::unique_ptr<OffsetEntry> MemoryOffsetStore::getOffsetEntry(const std::string& groupId,
                                                                 const std::string& topic,
                                                                 int partition) {
    std::lock_guard<std::mutex> lock(m_mutex);
    
    std::string key = makeKey(groupId, topic, partition);
    auto it = m_offsets.find(key);
    if (it != m_offsets.end()) {
        return std::make_unique<OffsetEntry>(it->second);
    }
    return nullptr;
}

bool MemoryOffsetStore::commitOffset(const std::string& groupId,
                                       const std::string& topic,
                                       int partition,
                                       int64_t offset,
                                       const std::string& metadata) {
    std::lock_guard<std::mutex> lock(m_mutex);
    
    OffsetEntry entry;
    entry.groupId = groupId;
    entry.topic = topic;
    entry.partition = partition;
    entry.offset = offset;
    entry.commitTimestamp = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()
    ).count();
    entry.expireTimestamp = -1;
    entry.metadata = metadata;
    
    std::string key = makeKey(groupId, topic, partition);
    m_offsets[key] = entry;
    
    return true;
}

bool MemoryOffsetStore::flush() {
    return true;
}

std::vector<OffsetEntry> MemoryOffsetStore::getGroupOffsets(const std::string& groupId) {
    std::lock_guard<std::mutex> lock(m_mutex);
    
    std::vector<OffsetEntry> result;
    for (const auto& [key, entry] : m_offsets) {
        if (entry.groupId == groupId) {
            result.push_back(entry);
        }
    }
    return result;
}

std::vector<OffsetEntry> MemoryOffsetStore::getTopicOffsets(const std::string& topic) {
    std::lock_guard<std::mutex> lock(m_mutex);
    
    std::vector<OffsetEntry> result;
    for (const auto& [key, entry] : m_offsets) {
        if (entry.topic == topic) {
            result.push_back(entry);
        }
    }
    return result;
}

bool MemoryOffsetStore::deleteGroupOffsets(const std::string& groupId) {
    std::lock_guard<std::mutex> lock(m_mutex);
    
    bool deleted = false;
    for (auto it = m_offsets.begin(); it != m_offsets.end();) {
        if (it->second.groupId == groupId) {
            it = m_offsets.erase(it);
            deleted = true;
        } else {
            ++it;
        }
    }
    return deleted;
}

size_t MemoryOffsetStore::cleanExpiredOffsets() {
    std::lock_guard<std::mutex> lock(m_mutex);
    
    size_t cleaned = 0;
    for (auto it = m_offsets.begin(); it != m_offsets.end();) {
        if (it->second.isExpired()) {
            it = m_offsets.erase(it);
            cleaned++;
        } else {
            ++it;
        }
    }
    return cleaned;
}

// ==================== FileOffsetStore 实现 ====================

FileOffsetStore::FileOffsetStore(const OffsetStoreConfig& config)
    : m_config(config)
    , m_currentFileSize(0)
    , m_currentSequence(0) {
}

FileOffsetStore::~FileOffsetStore() {
    shutdown();
}

bool FileOffsetStore::initialize() {
    if (m_isInitialized.load()) {
        return true;
    }
    
    try {
        // 创建存储目录
        if (!std::filesystem::exists(m_config.storePath)) {
            std::filesystem::create_directories(m_config.storePath);
        }
        
        // 从现有文件恢复
        recoverFromFiles();
        
        // 打开新的日志文件
        if (!openNewLogFile()) {
            return false;
        }
        
        m_isRunning.store(true);
        m_isInitialized.store(true);
        return true;
    } catch (const std::exception&) {
        return false;
    }
}

void FileOffsetStore::shutdown() {
    if (!m_isInitialized.load()) {
        return;
    }
    
    // 先刷新
    flush();
    
    // 创建检查点
    createCheckpoint();
    
    // 关闭文件
    closeCurrentFile();
    
    m_isRunning.store(false);
    m_isInitialized.store(false);
}

int64_t FileOffsetStore::getOffset(const std::string& groupId,
                                     const std::string& topic,
                                     int partition) {
    auto entry = getOffsetEntry(groupId, topic, partition);
    if (entry) {
        return entry->offset;
    }
    return -1;
}

std::unique_ptr<OffsetEntry> FileOffsetStore::getOffsetEntry(const std::string& groupId,
                                                               const std::string& topic,
                                                               int partition) {
    std::lock_guard<std::mutex> lock(m_offsetsMutex);
    
    std::string key = makeKey(groupId, topic, partition);
    auto it = m_offsets.find(key);
    if (it != m_offsets.end()) {
        return std::make_unique<OffsetEntry>(it->second);
    }
    return nullptr;
}

bool FileOffsetStore::commitOffset(const std::string& groupId,
                                     const std::string& topic,
                                     int partition,
                                     int64_t offset,
                                     const std::string& metadata) {
    OffsetEntry entry;
    entry.groupId = groupId;
    entry.topic = topic;
    entry.partition = partition;
    entry.offset = offset;
    entry.commitTimestamp = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()
    ).count();
    entry.expireTimestamp = -1;
    entry.metadata = metadata;
    
    // 先更新内存
    {
        std::lock_guard<std::mutex> lock(m_offsetsMutex);
        std::string key = makeKey(groupId, topic, partition);
        m_offsets[key] = entry;
    }
    
    // 追加到日志文件
    if (m_config.enablePersistence) {
        std::lock_guard<std::mutex> lock(m_fileMutex);
        
        if (needsRoll()) {
            if (!rollLogFile()) {
                return false;
            }
        }
        
        if (!appendToLogFile(entry)) {
            return false;
        }
    }
    
    return true;
}

bool FileOffsetStore::flush() {
    std::lock_guard<std::mutex> lock(m_fileMutex);
    
    if (m_currentLogFile.is_open()) {
        m_currentLogFile.flush();
    }
    return true;
}

std::vector<OffsetEntry> FileOffsetStore::getGroupOffsets(const std::string& groupId) {
    std::lock_guard<std::mutex> lock(m_offsetsMutex);
    
    std::vector<OffsetEntry> result;
    for (const auto& [key, entry] : m_offsets) {
        if (entry.groupId == groupId) {
            result.push_back(entry);
        }
    }
    return result;
}

std::vector<OffsetEntry> FileOffsetStore::getTopicOffsets(const std::string& topic) {
    std::lock_guard<std::mutex> lock(m_offsetsMutex);
    
    std::vector<OffsetEntry> result;
    for (const auto& [key, entry] : m_offsets) {
        if (entry.topic == topic) {
            result.push_back(entry);
        }
    }
    return result;
}

bool FileOffsetStore::deleteGroupOffsets(const std::string& groupId) {
    std::lock_guard<std::mutex> lock(m_offsetsMutex);
    
    bool deleted = false;
    for (auto it = m_offsets.begin(); it != m_offsets.end();) {
        if (it->second.groupId == groupId) {
            it = m_offsets.erase(it);
            deleted = true;
        } else {
            ++it;
        }
    }
    return deleted;
}

size_t FileOffsetStore::cleanExpiredOffsets() {
    std::lock_guard<std::mutex> lock(m_offsetsMutex);
    
    size_t cleaned = 0;
    for (auto it = m_offsets.begin(); it != m_offsets.end();) {
        if (it->second.isExpired()) {
            it = m_offsets.erase(it);
            cleaned++;
        } else {
            ++it;
        }
    }
    return cleaned;
}

size_t FileOffsetStore::recoverFromFiles() {
    std::vector<std::string> logFiles = listLogFiles();
    if (logFiles.empty()) {
        return 0;
    }
    
    size_t totalEntries = 0;
    std::unordered_map<std::string, OffsetEntry> recoveredOffsets;
    
    // 从最早到最新的文件顺序读取
    for (const auto& filePath : logFiles) {
        std::vector<OffsetEntry> entries;
        size_t parsed = parseLogFile(filePath, entries);
        
        // 应用到恢复的偏移量中，后面的覆盖前面的
        for (const auto& entry : entries) {
            std::string key = entry.key();
            recoveredOffsets[key] = entry;
            totalEntries++;
        }
    }
    
    // 更新到内存
    {
        std::lock_guard<std::mutex> lock(m_offsetsMutex);
        m_offsets = std::move(recoveredOffsets);
    }
    
    return totalEntries;
}

bool FileOffsetStore::createCheckpoint() {
    if (!m_config.enablePersistence) {
        return true;
    }
    
    std::lock_guard<std::mutex> lock(m_offsetsMutex);
    
    try {
        // 生成检查点文件名
        std::string checkpointPath = m_config.storePath + "/offset.checkpoint";
        std::string tempPath = checkpointPath + ".tmp";
        
        // 写入所有偏移量到临时文件
        std::ofstream file(tempPath);
        if (!file.is_open()) {
            return false;
        }
        
        // 写入版本号
        file << "VERSION=1" << std::endl;
        
        // 写入所有偏移量
        for (const auto& [key, entry] : m_offsets) {
            file << entry.serialize() << std::endl;
        }
        
        file.close();
        
        // 原子替换
        if (std::filesystem::exists(checkpointPath)) {
            std::filesystem::remove(checkpointPath);
        }
        std::filesystem::rename(tempPath, checkpointPath);
        
        return true;
    } catch (const std::exception&) {
        return false;
    }
}

bool FileOffsetStore::openNewLogFile() {
    try {
        closeCurrentFile();
        
        m_currentSequence++;
        std::string fileName = generateLogFileName(m_currentSequence);
        m_currentLogFilePath = m_config.storePath + "/" + fileName;
        
        m_currentLogFile.open(m_currentLogFilePath, std::ios::app);
        if (!m_currentLogFile.is_open()) {
            return false;
        }
        
        m_currentFileSize = 0;
        return true;
    } catch (const std::exception&) {
        return false;
    }
}

void FileOffsetStore::closeCurrentFile() {
    if (m_currentLogFile.is_open()) {
        m_currentLogFile.flush();
        m_currentLogFile.close();
    }
}

bool FileOffsetStore::rollLogFile() {
    // 先刷新
    flush();
    
    // 关闭当前文件
    closeCurrentFile();
    
    // 清理旧文件
    std::vector<std::string> logFiles = listLogFiles();
    if (logFiles.size() > static_cast<size_t>(m_config.maxBackupFiles)) {
        size_t toDelete = logFiles.size() - m_config.maxBackupFiles;
        for (size_t i = 0; i < toDelete; ++i) {
            try {
                std::filesystem::remove(logFiles[i]);
            } catch (const std::exception&) {
            }
        }
    }
    
    // 打开新文件
    return openNewLogFile();
}

bool FileOffsetStore::appendToLogFile(const OffsetEntry& entry) {
    if (!m_currentLogFile.is_open()) {
        return false;
    }
    
    std::string line = entry.serialize() + "\n";
    m_currentLogFile.write(line.c_str(), line.size());
    
    if (!m_currentLogFile.good()) {
        return false;
    }
    
    m_currentFileSize += line.size();
    return true;
}

std::string FileOffsetStore::generateLogFileName(uint64_t sequence) {
    std::ostringstream oss;
    oss << "offset-" << std::setw(12) << std::setfill('0') << sequence << ".log";
    return oss.str();
}

std::vector<std::string> FileOffsetStore::listLogFiles() {
    std::vector<std::string> files;
    
    try {
        for (const auto& entry : std::filesystem::directory_iterator(m_config.storePath)) {
            if (entry.is_regular_file()) {
                std::string name = entry.path().filename().string();
                if (name.starts_with("offset-") && name.ends_with(".log")) {
                    files.push_back(entry.path().string());
                }
            }
        }
        
        // 按文件名排序（按序列号递增）
        std::sort(files.begin(), files.end());
    } catch (const std::exception&) {
    }
    
    return files;
}

size_t FileOffsetStore::parseLogFile(const std::string& filePath, 
                                       std::vector<OffsetEntry>& entries) {
    try {
        std::ifstream file(filePath);
        if (!file.is_open()) {
            return 0;
        }
        
        size_t count = 0;
        std::string line;
        
        while (std::getline(file, line)) {
            if (line.empty() || line.starts_with('#') || line.starts_with("VERSION=")) {
                continue;
            }
            
            OffsetEntry entry;
            if (OffsetEntry::deserialize(line, entry)) {
                entries.push_back(entry);
                count++;
            }
        }
        
        file.close();
        return count;
    } catch (const std::exception&) {
        return 0;
    }
}

bool FileOffsetStore::needsRoll() const {
    return m_currentFileSize >= m_config.maxFileSize;
}

} // namespace mq
