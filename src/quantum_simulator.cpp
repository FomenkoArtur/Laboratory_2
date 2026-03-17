#include <iostream>
#include <thread>
#include <vector>
#include <queue>
#include <mutex>
#include <semaphore>
#include <chrono>
#include <random>
#include <unordered_map>
#include <atomic>
#include <condition_variable>
#include <iterator>
#include <cstdlib>

#include "quantum_simulator.h"

struct QuantumTask {
    int id;
    int priority;
    bool critical;
    int duration;
};

struct QuantumCompare {
    bool operator()(const QuantumTask& a, const QuantumTask& b) const {
        if (a.critical != b.critical) {
            return !a.critical && b.critical;
        }
        if (a.priority != b.priority) {
            return a.priority > b.priority;
        }
        return a.duration > b.duration;
    }
};

std::priority_queue<QuantumTask, std::vector<QuantumTask>, QuantumCompare> quantumQueue;
std::mutex queueMutex;
std::mutex outputMutex;

std::counting_semaphore<4> processors(4);

bool allTasksDistributed = false;

struct ActiveTask {
    QuantumTask task;
    std::thread::id workerId;
    std::chrono::steady_clock::time_point startTime;
};

std::unordered_map<int, ActiveTask> activeTasks;
std::mutex activeMutex;
std::atomic<bool> processorFailed{false};
std::condition_variable failureCV;

void processor_failure_simulator() {
    std::this_thread::sleep_for(std::chrono::seconds(2));

    std::unique_lock<std::mutex> lock(activeMutex);
    if (activeTasks.empty()) {
        lock.unlock();
        std::lock_guard<std::mutex> outLock(outputMutex);
        std::cout << "[FAILURE] Нет активных задач, отказ не происходит.\n";
        return;
    }

    auto it = activeTasks.begin();
    std::advance(it, std::rand() % activeTasks.size());
    int failedTaskId = it->first;
    ActiveTask failedTask = it->second;
    lock.unlock();

    processorFailed.store(true);
    std::this_thread::sleep_for(std::chrono::milliseconds(150));
    processorFailed.store(false);

    processors.acquire();

    std::lock_guard<std::mutex> outLock(outputMutex);
    std::cout << "[FAILURE] Процессор, выполнявший задачу " << failedTaskId
              << ", вышел из строя. Задача возвращена в очередь.\n";
}

void quantum_worker(int workerId) {
    while (true) {
        QuantumTask task{};
        bool hasTask = false;

        {
            std::lock_guard<std::mutex> lock(queueMutex);
            if (!quantumQueue.empty()) {
                task = quantumQueue.top();
                quantumQueue.pop();
                hasTask = true;
            } else if (allTasksDistributed) {
                break;
            }
        }

        if (!hasTask) {
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
            continue;
        }

        {
            std::lock_guard<std::mutex> lock(activeMutex);
            if (task.duration > 3 && activeTasks.size() >= 4) {
                int d1 = task.duration / 2;
                int d2 = task.duration - d1;

                QuantumTask part1{task.id * 10 + 1, task.priority, task.critical, d1};
                QuantumTask part2{task.id * 10 + 2, task.priority, task.critical, d2};

                {
                    std::lock_guard<std::mutex> qLock(queueMutex);
                    quantumQueue.push(part1);
                    quantumQueue.push(part2);
                }

                std::lock_guard<std::mutex> outLock(outputMutex);
                std::cout << "[OVERLOAD] Задача " << task.id
                          << " разделена на подзадачи "
                          << part1.id << " и " << part2.id << "\n";

                continue;
            }
        }

        processors.acquire();

        {
            std::lock_guard<std::mutex> lock(activeMutex);
            activeTasks[task.id] = {task, std::this_thread::get_id(), std::chrono::steady_clock::now()};
        }

        {
            std::lock_guard<std::mutex> outLock(outputMutex);
            std::cout << "[WORKER " << workerId << "] Начал задачу "
                      << task.id << " (priority=" << task.priority
                      << ", critical=" << (task.critical ? "yes" : "no")
                      << ", duration=" << task.duration << ")\n";
        }

        const int checkIntervalMs = 100;
        int elapsedMs = 0;
        bool failed = false;

        while (elapsedMs < task.duration * 1000) {
            if (processorFailed.load()) {
                failed = true;
                break;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(checkIntervalMs));
            elapsedMs += checkIntervalMs;
        }

        if (failed) {
            {
                std::lock_guard<std::mutex> lock(queueMutex);
                task.priority = 0;
                quantumQueue.push(task);
            }
            {
                std::lock_guard<std::mutex> lock(activeMutex);
                activeTasks.erase(task.id);
            }
            {
                std::lock_guard<std::mutex> outLock(outputMutex);
                std::cout << "[WORKER " << workerId << "] Процессор отказал, задача "
                          << task.id << " возвращена в очередь (приоритет повышен).\n";
            }
            processors.release();
        } else {
            {
                std::lock_guard<std::mutex> outLock(outputMutex);
                std::cout << "[WORKER " << workerId << "] Завершил задачу " << task.id << "\n";
            }
            {
                std::lock_guard<std::mutex> lock(activeMutex);
                activeTasks.erase(task.id);
            }
            processors.release();
        }
    }
}

void run_quantum_simulator() {
    std::random_device rd;
    std::mt19937 gen(rd());
    std::uniform_int_distribution<> prioDist(1, 3);
    std::uniform_int_distribution<> durDist(1, 5);
    std::bernoulli_distribution critDist(0.3);

    std::srand(static_cast<unsigned>(std::chrono::steady_clock::now().time_since_epoch().count()));

    {
        std::lock_guard<std::mutex> lock(queueMutex);
        for (int i = 1; i <= 10; ++i) {
            QuantumTask t{};
            t.id = i;
            t.priority = prioDist(gen);
            t.duration = durDist(gen);
            t.critical = critDist(gen);

            quantumQueue.push(t);

            std::lock_guard<std::mutex> outLock(outputMutex);
            std::cout << "[INIT] Добавлена задача " << t.id
                      << " (priority=" << t.priority
                      << ", critical=" << (t.critical ? "yes" : "no")
                      << ", duration=" << t.duration << ")\n";
        }
        allTasksDistributed = true;
    }

    std::thread failureThread(processor_failure_simulator);

    std::vector<std::thread> workers;
    workers.reserve(10);
    for (int i = 0; i < 10; ++i) {
        workers.emplace_back(quantum_worker, i + 1);
    }

    for (auto& th : workers) {
        th.join();
    }
    failureThread.join();

    std::lock_guard<std::mutex> outLock(outputMutex);
    std::cout << "Все квантовые задачи выполнены.\n";
}

