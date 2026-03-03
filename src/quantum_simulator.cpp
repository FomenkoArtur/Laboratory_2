#include <iostream>
#include <thread>
#include <vector>
#include <queue>
#include <mutex>
#include <semaphore>
#include <chrono>
#include <random>

#include "quantum_simulator.h"

// Описание задачи квантового симулятора
struct QuantumTask {
    int id;
    int priority;      // чем меньше, тем выше приоритет
    bool critical;     // критически важная задача
    int duration;      // "время" выполнения в секундах
};

// Компаратор для приоритетной очереди
struct QuantumCompare {
    bool operator()(const QuantumTask& a, const QuantumTask& b) const {
        // Сначала критические
        if (a.critical != b.critical) {
            return !a.critical && b.critical; // некритические "хуже"
        }
        // Затем по приоритету (меньше число — выше приоритет)
        if (a.priority != b.priority) {
            return a.priority > b.priority;
        }
        // Затем по времени (короче — раньше)
        return a.duration > b.duration;
    }
};

std::priority_queue<QuantumTask, std::vector<QuantumTask>, QuantumCompare> quantumQueue;
std::mutex queueMutex;
std::mutex outputMutex;

// 4 квантовых процессора
std::counting_semaphore<4> processors(4);

// Флаг остановки по окончанию задач
bool allTasksDistributed = false;

// Поток, моделирующий отказ одного процессора
void processor_failure_simulator() {
    std::this_thread::sleep_for(std::chrono::seconds(2));
    // "Ломаем" один процессор: забираем одно разрешение и не возвращаем
    processors.acquire();
    std::lock_guard<std::mutex> lock(outputMutex);
    std::cout << "[FAILURE] Один квантовый процессор вышел из строя. "
                 "Осталось 3 активных процессора.\n";
}

// Рабочий поток вычислений
void quantum_worker(int workerId) {
    while (true) {
        QuantumTask task{};
        bool hasTask = false;

        {
            std::lock_guard<std::mutex> lock(queueMutex);
            if (!quantumQueue.empty()) {
                // Забираем "самую важную" задачу
                task = quantumQueue.top();
                quantumQueue.pop();

                // Если очередь перегружена и задача "тяжёлая" — делим её
                if (task.duration > 3 && quantumQueue.size() > 3) {
                    int d1 = task.duration / 2;
                    int d2 = task.duration - d1;

                    QuantumTask part1{task.id * 10 + 1, task.priority, task.critical, d1};
                    QuantumTask part2{task.id * 10 + 2, task.priority, task.critical, d2};

                    quantumQueue.push(part1);
                    quantumQueue.push(part2);

                    std::lock_guard<std::mutex> outLock(outputMutex);
                    std::cout << "[OVERLOAD] Задача " << task.id
                              << " разделена на подзадачи "
                              << part1.id << " и " << part2.id << "\n";

                    // Переходим к следующему циклу: возьмём задачу заново
                    continue;
                }

                hasTask = true;
            } else if (allTasksDistributed) {
                break;
            }
        }

        if (!hasTask) {
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
            continue;
        }

        processors.acquire();

        {
            std::lock_guard<std::mutex> outLock(outputMutex);
            std::cout << "[WORKER " << workerId << "] Начал задачу "
                      << task.id << " (priority=" << task.priority
                      << ", critical=" << (task.critical ? "yes" : "no")
                      << ", duration=" << task.duration << ")\n";
        }

        std::this_thread::sleep_for(std::chrono::seconds(task.duration));

        {
            std::lock_guard<std::mutex> outLock(outputMutex);
            std::cout << "[WORKER " << workerId << "] Завершил задачу "
                      << task.id << "\n";
        }

        processors.release();
    }
}

void run_quantum_simulator() {
    std::random_device rd;
    std::mt19937 gen(rd());
    std::uniform_int_distribution<> prioDist(1, 3);   // 1 — самый высокий приоритет
    std::uniform_int_distribution<> durDist(1, 5);    // "время" задачи
    std::bernoulli_distribution critDist(0.3);        // ~30% критических задач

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

