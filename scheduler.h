#pragma once

#include <string>
#include <vector>
#include <unordered_map>
#include <unordered_set>
#include <memory>
#include <queue>
#include <mutex>
#include <condition_variable>
#include <thread>
#include <atomic>
#include <chrono>

struct Task {
    std::string id;
    std::string name;
    int priority; // Lower number means higher priority
    std::vector<std::string> depends_on;
    int duration_ms;
    double fail_probability = 0.0;
    int retries = 0;

    // Execution state
    int remaining_retries = 0;
    bool is_completed = false;
    bool is_failed = false;
    bool is_cancelled = false;
    
    // Graph state (for critical path and topological sort)
    int in_degree = 0;
    int early_start = 0;
    int early_finish = 0;
    
    // Tracking actual elapsed times
    std::chrono::time_point<std::chrono::high_resolution_clock> actual_start_time;
    std::chrono::time_point<std::chrono::high_resolution_clock> actual_end_time;
};

// Compare struct for the priority queue
// Note: std::priority_queue is a max-heap by default. We want min-heap behavior for priority (1 is highest).
struct TaskCompare {
    bool operator()(const Task* a, const Task* b) const {
        // If priority is same, maybe we can use critical path or just duration
        return a->priority > b->priority;
    }
};

class Scheduler {
public:
    Scheduler(int num_workers, bool generate_dot);
    ~Scheduler();

    bool load_tasks(const std::string& filename);
    bool build_and_validate_graph();
    void calculate_critical_path();
    void execute();
    void print_report();

private:
    void worker_thread(int worker_id);
    void cancel_downstream(const std::string& task_id);
    void generate_dot_file(const std::string& filename);

    int m_num_workers;
    bool m_generate_dot;
    
    std::unordered_map<std::string, std::shared_ptr<Task>> m_tasks;
    std::unordered_map<std::string, std::vector<std::string>> m_forward_edges; // Task -> Dependents

    // Concurrency components
    std::priority_queue<Task*, std::vector<Task*>, TaskCompare> m_ready_queue;
    std::mutex m_queue_mutex;
    std::condition_variable m_cv;
    std::vector<std::thread> m_workers;
    std::atomic<bool> m_stop_workers{false};
    
    std::atomic<int> m_active_tasks{0};
    std::atomic<int> m_tasks_completed{0};
    
    // Reporting
    std::chrono::time_point<std::chrono::high_resolution_clock> m_start_time;
    std::chrono::time_point<std::chrono::high_resolution_clock> m_end_time;
    int m_critical_path_length = 0;
    
    // A mutex for safe console logging
    std::mutex m_print_mutex;
};
