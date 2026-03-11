cmake_minimum_required(VERSION 3.10)
project(TaskScheduler VERSION 1.0)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED True)

# Add inclusion path for nlohmann/json
include_directories(${CMAKE_CURRENT_SOURCE_DIR}/include)

# Add the executable
add_executable(TaskScheduler main.cpp scheduler.cpp)

# Ensure pthread is linked if on Unix-like (though we use std::thread)
find_package(Threads REQUIRED)
target_link_libraries(TaskScheduler Threads::Threads)
