# 高性能消息队列系统 - CMakeLists.txt
cmake_minimum_required(VERSION 3.10)
project(HighPerformanceMQ)

# 设置C++标准
set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

# 启用多线程支持
find_package(Threads REQUIRED)

# 包含目录
include_directories(
    ${CMAKE_SOURCE_DIR}/include
    ${CMAKE_SOURCE_DIR}/include/core
    ${CMAKE_SOURCE_DIR}/include/persistence
    ${CMAKE_SOURCE_DIR}/include/pubsub
    ${CMAKE_SOURCE_DIR}/include/consumer
    ${CMAKE_SOURCE_DIR}/include/auth
    ${CMAKE_SOURCE_DIR}/include/monitoring
)

# 源文件
set(CORE_SOURCES
    src/core/Message.cpp
    src/core/Topic.cpp
    src/core/Queue.cpp
    src/core/Broker.cpp
)

set(PERSISTENCE_SOURCES
    src/persistence/MessageStore.cpp
    src/persistence/WAL.cpp
    src/persistence/OffsetStore.cpp
)

set(PUBSUB_SOURCES
    src/pubsub/Producer.cpp
    src/pubsub/Publisher.cpp
)

set(CONSUMER_SOURCES
    src/consumer/Consumer.cpp
    src/consumer/ConsumerGroup.cpp
    src/consumer/MessageFilter.cpp
)

set(AUTH_SOURCES
    src/auth/PermissionManager.cpp
    src/auth/User.cpp
)

set(MONITORING_SOURCES
    src/monitoring/StatusMonitor.cpp
    src/monitoring/Logger.cpp
)

# 创建静态库
add_library(HighPerformanceMQ STATIC
    ${CORE_SOURCES}
    ${PERSISTENCE_SOURCES}
    ${PUBSUB_SOURCES}
    ${CONSUMER_SOURCES}
    ${AUTH_SOURCES}
    ${MONITORING_SOURCES}
)

# 链接线程库
target_link_libraries(HighPerformanceMQ PRIVATE Threads::Threads)

# 示例程序
add_executable(basic_example examples/basic_example.cpp)
target_link_libraries(basic_example PRIVATE HighPerformanceMQ Threads::Threads)

add_executable(pubsub_example examples/pubsub_example.cpp)
target_link_libraries(pubsub_example PRIVATE HighPerformanceMQ Threads::Threads)

add_executable(persistence_example examples/persistence_example.cpp)
target_link_libraries(persistence_example PRIVATE HighPerformanceMQ Threads::Threads)

add_executable(concurrent_example examples/concurrent_example.cpp)
target_link_libraries(concurrent_example PRIVATE HighPerformanceMQ Threads::Threads)

add_executable(full_example examples/full_example.cpp)
target_link_libraries(full_example PRIVATE HighPerformanceMQ Threads::Threads)

# 测试程序
enable_testing()
add_executable(core_tests tests/core_tests.cpp)
target_link_libraries(core_tests PRIVATE HighPerformanceMQ Threads::Threads)
add_test(NAME CoreTests COMMAND core_tests)

# 编译器选项
if(MSVC)
    target_compile_options(HighPerformanceMQ PRIVATE /W4)
    target_compile_options(basic_example PRIVATE /W4)
    target_compile_options(pubsub_example PRIVATE /W4)
    target_compile_options(persistence_example PRIVATE /W4)
    target_compile_options(concurrent_example PRIVATE /W4)
    target_compile_options(full_example PRIVATE /W4)
    target_compile_options(core_tests PRIVATE /W4)
else()
    target_compile_options(HighPerformanceMQ PRIVATE -Wall -Wextra -Wpedantic -O2)
    target_compile_options(basic_example PRIVATE -Wall -Wextra -Wpedantic -O2)
    target_compile_options(pubsub_example PRIVATE -Wall -Wextra -Wpedantic -O2)
    target_compile_options(persistence_example PRIVATE -Wall -Wextra -Wpedantic -O2)
    target_compile_options(concurrent_example PRIVATE -Wall -Wextra -Wpedantic -O2)
    target_compile_options(full_example PRIVATE -Wall -Wextra -Wpedantic -O2)
    target_compile_options(core_tests PRIVATE -Wall -Wextra -Wpedantic -O2)
endif()
