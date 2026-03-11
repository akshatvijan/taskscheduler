#include "scheduler.h"
#include <iostream>
#include <fstream>
#include <random>
#include <algorithm>
#include <sstream>
#include <json.hpp>

using json = nlohmann::json;

Scheduler::Scheduler(int num_workers, bool generate_dot)
    : m_num_workers(num_workers), m_generate_dot(generate_dot) {}

Scheduler::~Scheduler() {
    m_stop_workers = true;
    m_cv.notify_all();
    for (auto& worker : m_workers) {
        if (worker.joinable()) {
            worker.join();
        }
    }
}

bool Scheduler::load_tasks(const std::string& filename) {
    std::ifstream file(filename);
    if (!file.is_open()) {
        std::cerr << "Error: Could not open file " << filename << std::endl;
        return false;
    }

    try {
        json j;
        file >> j;
        
        for (const auto& task_json : j["tasks"]) {
            auto task = std::make_shared<Task>();
            task->id = task_json["id"].get<std::string>();
            task->name = task_json["name"].get<std::string>();
            task->priority = task_json.value("priority", 1);
            task->duration_ms = task_json.value("duration_ms", 100);
            task->fail_probability = task_json.value("fail_probability", 0.0);
            task->retries = task_json.value("retries", 0);
            task->remaining_retries = task->retries;
            
            if (task_json.contains("depends_on")) {
                for (const auto& dep : task_json["depends_on"]) {
                    task->depends_on.push_back(dep.get<std::string>());
                }
            }
            
            m_tasks[task->id] = task;
        }
    } catch (const std::exception& e) {
        std::cerr << "JSON Parsing error: " << e.what() << std::endl;
        return false;
    }
    
    return true;
}

bool Scheduler::build_and_validate_graph() {
    // 1. Build forward edges and in-degrees
    for (const auto& kv : m_tasks) {
        const auto& task_id = kv.first;
        const auto& task = kv.second;
        m_forward_edges[task_id] = std::vector<std::string>(); // Ensure node in graph
        task->in_degree = task->depends_on.size();
        
        for (const auto& dep_id : task->depends_on) {
            if (m_tasks.find(dep_id) == m_tasks.end()) {
                std::cerr << "Error: Task " << task_id << " depends on unknown task " << dep_id << std::endl;
                return false;
            }
            m_forward_edges[dep_id].push_back(task_id);
        }
    }

    // 2. Kahn's Algorithm for cycle detection
    std::queue<std::string> q;
    std::unordered_map<std::string, int> temp_in_degree;
    
    for (const auto& kv : m_tasks) {
        const auto& task_id = kv.first;
        const auto& task = kv.second;
        temp_in_degree[task_id] = task->in_degree;
        if (task->in_degree == 0) {
            q.push(task_id);
        }
    }

    int visited_count = 0;
    while (!q.empty()) {
        std::string curr = q.front();
        q.pop();
        visited_count++;
        
        for (const auto& neighbor : m_forward_edges[curr]) {
            temp_in_degree[neighbor]--;
            if (temp_in_degree[neighbor] == 0) {
                q.push(neighbor);
            }
        }
    }

    if (visited_count != m_tasks.size()) {
        std::cerr << "Error: Cycle detected in task dependencies!" << std::endl;
        return false;
    }

    return true;
}

void Scheduler::calculate_critical_path() {
    // Topologically sorted array based on forward edges
    // Compute early start and early finish for each node
    
    std::queue<std::string> q;
    std::unordered_map<std::string, int> temp_in_degree;
    std::vector<std::string> topo_order;
    
    for (const auto& kv : m_tasks) {
        const auto& task_id = kv.first;
        const auto& task = kv.second;
        temp_in_degree[task_id] = task->in_degree;
        task->early_start = 0;
        task->early_finish = task->duration_ms;
        if (task->in_degree == 0) {
            q.push(task_id);
        }
    }

    while (!q.empty()) {
        std::string curr = q.front();
        q.pop();
        topo_order.push_back(curr);
        
        for (const auto& neighbor : m_forward_edges[curr]) {
            temp_in_degree[neighbor]--;
            if (m_tasks[neighbor]->early_start < m_tasks[curr]->early_finish) {
                m_tasks[neighbor]->early_start = m_tasks[curr]->early_finish;
                m_tasks[neighbor]->early_finish = m_tasks[neighbor]->early_start + m_tasks[neighbor]->duration_ms;
            }
            if (temp_in_degree[neighbor] == 0) {
                q.push(neighbor);
            }
        }
    }

    m_critical_path_length = 0;
    for (const auto& kv : m_tasks) {
        const auto& task_id = kv.first;
        const auto& task = kv.second;
        if (task->early_finish > m_critical_path_length) {
            m_critical_path_length = task->early_finish;
        }
    }
}

void Scheduler::cancel_downstream(const std::string& task_id) {
    std::queue<std::string> q;
    for (const auto& neighbor : m_forward_edges[task_id]) {
        q.push(neighbor);
    }
    
    while (!q.empty()) {
        std::string curr = q.front();
        q.pop();
        
        auto& task = m_tasks[curr];
        if (!task->is_cancelled && !task->is_completed && !task->is_failed) {
            task->is_cancelled = true;
            m_tasks_completed++;
            
            {
                std::lock_guard<std::mutex> lock(m_print_mutex);
                auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::high_resolution_clock::now() - m_start_time).count();
                std::cout << "[CANCELLED @ " << elapsed << "ms] Task " << curr << " cancelled due to upstream failure.\n";
            }
            
            for (const auto& neighbor : m_forward_edges[curr]) {
                q.push(neighbor);
            }
        }
    }
}

void Scheduler::worker_thread(int worker_id) {
    std::random_device rd;
    std::mt19937 gen(rd());
    std::uniform_real_distribution<> dis(0.0, 1.0);

    while (true) {
        Task* current_task = nullptr;
        
        {
            std::unique_lock<std::mutex> lock(m_queue_mutex);
            m_cv.wait(lock, [this]() {
                return m_stop_workers || !m_ready_queue.empty();
            });
            
            if (m_stop_workers && m_ready_queue.empty()) {
                return;
            }
            
            if (!m_ready_queue.empty()) {
                current_task = m_ready_queue.top();
                m_ready_queue.pop();
            }
        }
        
        if (!current_task) continue;
        
        if (current_task->is_cancelled) {
            continue; // Skip if it was cancelled
        }
        
        m_active_tasks++;
        
        {
            std::lock_guard<std::mutex> lock(m_print_mutex);
            auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::high_resolution_clock::now() - m_start_time).count();
            std::cout << "[WORKER " << worker_id << " @ " << elapsed << "ms] STARTING: Task " << current_task->id 
                      << " (" << current_task->name << ") Priority: " << current_task->priority << "\n";
        }
        
        // Record start time right before we simulate actual execution
        current_task->actual_start_time = std::chrono::high_resolution_clock::now();
        
        // Simulate execution
        std::this_thread::sleep_for(std::chrono::milliseconds(current_task->duration_ms));
        
        bool fail = (current_task->fail_probability > 0.0) && (dis(gen) < current_task->fail_probability);
        
        if (fail) {
            if (current_task->remaining_retries > 0) {
                current_task->remaining_retries--;
                {
                    std::lock_guard<std::mutex> lock(m_print_mutex);
                    auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::high_resolution_clock::now() - m_start_time).count();
                    std::cout << "[WORKER " << worker_id << " @ " << elapsed << "ms] FAILED: Task " << current_task->id 
                              << ". Retrying... (" << current_task->remaining_retries << " retries left)\n";
                }
                
                // Put back in queue
                std::lock_guard<std::mutex> lock(m_queue_mutex);
                m_ready_queue.push(current_task);
                m_active_tasks--;
                m_cv.notify_one();
                continue;
            } else {
                current_task->is_failed = true;
                current_task->actual_end_time = std::chrono::high_resolution_clock::now(); // Capture time on final failure
                m_tasks_completed++;
                {
                    std::lock_guard<std::mutex> lock(m_print_mutex);
                    auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::high_resolution_clock::now() - m_start_time).count();
                    std::cout << "[WORKER " << worker_id << " @ " << elapsed << "ms] *FATAL*: Task " << current_task->id 
                              << " failed after all retries.\n";
                }
                
                // Cancel downstream
                cancel_downstream(current_task->id);
            }
        } else {
            current_task->is_completed = true;
            current_task->actual_end_time = std::chrono::high_resolution_clock::now(); // Capture time on success
            m_tasks_completed++;
            {
                std::lock_guard<std::mutex> lock(m_print_mutex);
                auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::high_resolution_clock::now() - m_start_time).count();
                std::cout << "[WORKER " << worker_id << " @ " << elapsed << "ms] FINISHED: Task " << current_task->id << "\n";
            }
            
            // Notify dependents
            for (const auto& dependent_id : m_forward_edges[current_task->id]) {
                auto& dependent_task = m_tasks[dependent_id];
                int new_in_degree = --dependent_task->in_degree;
                if (new_in_degree == 0 && !dependent_task->is_cancelled) {
                    std::lock_guard<std::mutex> lock(m_queue_mutex);
                    m_ready_queue.push(dependent_task.get());
                    m_cv.notify_one();
                }
            }
        }
        
        m_active_tasks--;
        if (m_tasks_completed.load() == m_tasks.size()) {
            // Wake up main thread or signal completion
            m_cv.notify_all();
        }
    }
}

void Scheduler::generate_dot_file(const std::string& filename) {
    std::ofstream out(filename);
    if (!out.is_open()) return;
    
    out << "digraph TaskGraph {\n";
    out << "  node [shape=box, style=filled, fontname=\"Arial\"];\n";
    
    for (const auto& kv : m_tasks) {
        const auto& id = kv.first;
        const auto& task = kv.second;
        std::string color = "lightgrey";
        if (task->is_completed) color = "lightgreen";
        else if (task->is_failed) color = "tomato";
        else if (task->is_cancelled) color = "orange";
        
        out << "  \"" << id << "\" [label=\"" << id << "\\n" << task->name 
            << "\\nDuration: " << task->duration_ms << "ms\", fillcolor=\"" << color << "\"];\n";
            
        for (const auto& dep : m_forward_edges[id]) {
            out << "  \"" << id << "\" -> \"" << dep << "\";\n";
        }
    }
    
    out << "}\n";
    out << "/* Use 'dot -Tpng graph.dot -o graph.png' to render */\n";
}

void Scheduler::execute() {
    m_start_time = std::chrono::high_resolution_clock::now();
    
    // Push initial ready tasks
    {
        std::lock_guard<std::mutex> lock(m_queue_mutex);
        for (auto& kv : m_tasks) {
            const auto& id = kv.first;
            auto& task = kv.second;
            if (task->in_degree == 0) {
                m_ready_queue.push(task.get());
            }
        }
    }
    
    // Start workers
    for (int i = 0; i < m_num_workers; ++i) {
        m_workers.emplace_back(&Scheduler::worker_thread, this, i + 1);
    }
    
    // Wait for completion
    while (m_tasks_completed.load() < m_tasks.size()) {
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    
    m_end_time = std::chrono::high_resolution_clock::now();
    
    // Stop workers
    m_stop_workers = true;
    m_cv.notify_all();
    for (auto& worker : m_workers) {
        if (worker.joinable()) {
            worker.join();
        }
    }
    m_workers.clear();

    if (m_generate_dot) {
        generate_dot_file("graph.dot");
        std::cout << "\nGenerated graph.dot visualizer file.\n";
    }
}

void Scheduler::print_report() {
    auto duration = std::chrono::duration_cast<std::chrono::milliseconds>(m_end_time - m_start_time).count();
    
    std::cout << "\n============================================\n";
    std::cout << "            FINAL REPORT                    \n";
    std::cout << "============================================\n";
    std::cout << "Total Tasks      : " << m_tasks.size() << "\n";
    std::cout << "Theoretical Min Time (Critical Path): " << m_critical_path_length << " ms\n";
    std::cout << "Actual Wall-Clock Time              : " << duration << " ms\n";
    std::cout << "Efficiency Penalty / Concurrency Wait: " << (duration - m_critical_path_length) << " ms\n";
    
    int completed = 0, failed = 0, cancelled = 0;
    for (const auto& kv : m_tasks) {
        const auto& id = kv.first;
        const auto& task = kv.second;
        if (task->is_completed) completed++;
        if (task->is_failed) failed++;
        if (task->is_cancelled) cancelled++;
    }
    
    std::cout << "Completed: " << completed << ", Failed: " << failed << ", Cancelled: " << cancelled << "\n";
    std::cout << "--------------------------------------------\n";
    std::cout << "          PER-TASK TIMING REPORT            \n";
    std::cout << "--------------------------------------------\n";
    for (const auto& kv : m_tasks) {
        const auto& id = kv.first;
        const auto& task = kv.second;
        if (task->is_completed || task->is_failed) {
            auto task_start_ms = std::chrono::duration_cast<std::chrono::milliseconds>(task->actual_start_time - m_start_time).count();
            auto task_end_ms = std::chrono::duration_cast<std::chrono::milliseconds>(task->actual_end_time - m_start_time).count();
            std::cout << "Task " << id << " [" << (task->is_completed ? "COMPLETED" : "FAILED") << "]\n";
            std::cout << "  Start Time : " << task_start_ms << " ms\n";
            std::cout << "  End Time   : " << task_end_ms << " ms\n";
        } else if (task->is_cancelled) {
            std::cout << "Task " << id << " [CANCELLED]\n";
        } else {
            std::cout << "Task " << id << " [UNKNOWN STATE]\n";
        }
    }
    
    std::cout << "============================================\n";
}
