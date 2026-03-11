#include <iostream>
#include <string>
#include <vector>
#include "scheduler.h"

void print_usage(const char* prog_name) {
    std::cout << "Usage: " << prog_name << " [options]\n\n"
              << "Options:\n"
              << "  --file <path>       Path to JSON file containing tasks (default: tasks.json)\n"
              << "  --workers <N>       Number of worker threads (default: 4)\n"
              << "  --generate-dot      Generate graph.dot visualizing the dependency graph\n"
              << "  --help              Show this help message\n";
}

int main(int argc, char** argv) {
    std::string filename = "tasks.json";
    int workers = 4;
    bool generate_dot = false;
    
    // Simple argument parsing
    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        if (arg == "--help" || arg == "-h") {
            print_usage(argv[0]);
            return 0;
        } else if (arg == "--file") {
            if (i + 1 < argc) {
                filename = argv[++i];
            } else {
                std::cerr << "Error: --file requires an argument\n";
                return 1;
            }
        } else if (arg == "--workers") {
            if (i + 1 < argc) {
                workers = std::stoi(argv[++i]);
            } else {
                std::cerr << "Error: --workers requires an argument\n";
                return 1;
            }
        } else if (arg == "--generate-dot") {
            generate_dot = true;
        } else {
            std::cerr << "Unknown argument: " << arg << "\n";
            print_usage(argv[0]);
            return 1;
        }
    }
    
    std::cout << "--- Task Scheduler ---\n"
              << "Tasks File : " << filename << "\n"
              << "Workers    : " << workers << "\n"
              << "Config     : " << (generate_dot ? "+dot " : "") << "\n"
              << "----------------------\n\n";

    Scheduler scheduler(workers, generate_dot);
    
    std::cout << "[INIT] Loading tasks...\n";
    if (!scheduler.load_tasks(filename)) {
        std::cerr << "Failed to load tasks from " << filename << ".\n";
        return 1;
    }
    
    std::cout << "[INIT] Building graph & checking cycles...\n";
    if (!scheduler.build_and_validate_graph()) {
        std::cerr << "Validation failed. Exiting.\n";
        return 1;
    }
    
    std::cout << "[INIT] Calculating Critical Path constraint...\n";
    scheduler.calculate_critical_path();
    
    std::cout << "\n[EXECUTION STARTED]\n";
    scheduler.execute();
    std::cout << "[EXECUTION COMPLETED]\n";
    
    scheduler.print_report();
    
    return 0;
}
