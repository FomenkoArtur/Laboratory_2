#include <iostream>
#include <thread>
#include <vector>
#include <queue>
#include <mutex>
#include <semaphore>
#include <chrono>
#include <random>
#include <atomic>
#include <algorithm>

#include "energy_monitor.h"

struct DataPacket {
    int id;
    int stationId;
    int priority;
    bool critical;
    int processTime;
};

struct DataCompare {
    bool operator()(const DataPacket& a, const DataPacket& b) const {
        if (a.critical != b.critical) {
            return !a.critical && b.critical;
        }
        if (a.priority != b.priority) {
            return a.priority > b.priority;
        }
        return a.processTime > b.processTime;
    }
};

std::priority_queue<DataPacket, std::vector<DataPacket>, DataCompare> dataQueue;
std::mutex queueMutex;
std::mutex outputMutex;

constexpr int BASE_HANDLERS = 2;
constexpr int MAX_HANDLERS = 5;

std::counting_semaphore<MAX_HANDLERS> handlerSem(BASE_HANDLERS);

std::atomic<bool> emergencyMode{false};
std::atomic<int> currentHandlers{BASE_HANDLERS};

bool stationsFinished = false;
std::atomic<bool> stopServer{false};
std::vector<std::thread> serverThreads;
std::mutex threadsMutex;

void server_worker(int id) {
    while (!stopServer) {
        DataPacket packet{};
        bool hasPacket = false;

        {
            std::lock_guard<std::mutex> lock(queueMutex);
            if (!dataQueue.empty()) {
                packet = dataQueue.top();
                dataQueue.pop();
                hasPacket = true;
            } else if (stationsFinished && dataQueue.empty()) {
                break;
            }
        }

        if (!hasPacket) {
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
            continue;
        }

        if (emergencyMode && !packet.critical && packet.priority > 2) {
            std::lock_guard<std::mutex> outLock(outputMutex);
            std::cout << "[SERVER " << id << "] Отброшен пакет " << packet.id
                      << " (станция " << packet.stationId
                      << ", приоритет " << packet.priority << ")\n";
            continue;
        }

        handlerSem.acquire();

        {
            std::lock_guard<std::mutex> outLock(outputMutex);
            std::cout << "[SERVER " << id << "] Обработка пакета " << packet.id
                      << " (станция " << packet.stationId
                      << ", приоритет=" << packet.priority
                      << ", критич=" << (packet.critical ? "да" : "нет")
                      << ", время=" << packet.processTime << ")\n";
        }

        std::this_thread::sleep_for(std::chrono::seconds(packet.processTime));

        {
            std::lock_guard<std::mutex> outLock(outputMutex);
            std::cout << "[SERVER " << id << "] Завершена обработка пакета " << packet.id << "\n";
        }

        handlerSem.release();
    }

    std::lock_guard<std::mutex> outLock(outputMutex);
    std::cout << "[SERVER " << id << "] завершил работу.\n";
}

void load_monitor() {
    while (!stationsFinished || !dataQueue.empty()) {
        size_t queueSize;
        {
            std::lock_guard<std::mutex> lock(queueMutex);
            queueSize = dataQueue.size();
        }

        int oldHandlers = currentHandlers.load();
        int newHandlers = oldHandlers;

        if (queueSize > 8 && oldHandlers < MAX_HANDLERS) {
            newHandlers = std::min(MAX_HANDLERS, oldHandlers + 2);
        } else if (queueSize < 3 && oldHandlers > BASE_HANDLERS) {
            newHandlers = std::max(BASE_HANDLERS, oldHandlers - 1);
        }

        if (newHandlers != oldHandlers) {
            {
                std::lock_guard<std::mutex> lock(threadsMutex);
                int diff = newHandlers - oldHandlers;
                if (diff > 0) {
                    for (int i = 0; i < diff; ++i) {
                        int threadId = oldHandlers + i + 1;
                        serverThreads.emplace_back(server_worker, threadId);
                    }
                    handlerSem.release(diff);
                } else if (diff < 0) {
                    for (int i = 0; i < -diff; ++i) {
                        handlerSem.acquire();
                    }
                }
                currentHandlers.store(newHandlers);
            }

            std::lock_guard<std::mutex> outLock(outputMutex);
            std::cout << "[ADAPT] Изменено количество обработчиков: "
                      << oldHandlers << " -> " << newHandlers << "\n";
        }

        if (queueSize > 12 && !emergencyMode.load()) {
            emergencyMode.store(true);
            std::lock_guard<std::mutex> outLock(outputMutex);
            std::cout << "[EMERGENCY] Авария в энергосети! "
                         "Низкоприоритетные данные отбрасываются.\n";
        } else if (queueSize < 5 && emergencyMode.load()) {
            emergencyMode.store(false);
            std::lock_guard<std::mutex> outLock(outputMutex);
            std::cout << "[EMERGENCY] Авария снята, возврат к нормальному режиму.\n";
        }

        std::this_thread::sleep_for(std::chrono::milliseconds(200));
    }

    stopServer = true;
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    {
        std::lock_guard<std::mutex> lock(threadsMutex);
        for (auto& th : serverThreads) {
            if (th.joinable()) th.join();
        }
        serverThreads.clear();
    }

    std::lock_guard<std::mutex> outLock(outputMutex);
    std::cout << "[MONITOR] Монитор нагрузки завершил работу.\n";
}

void station_thread(int stationId, int packetsCount) {
    std::random_device rd;
    std::mt19937 gen(rd());
    std::uniform_int_distribution<> prioDist(1, 3);
    std::uniform_int_distribution<> timeDist(1, 3);
    std::bernoulli_distribution critDist(0.2);

    for (int i = 0; i < packetsCount; ++i) {
        DataPacket p{};
        p.id = stationId * 100 + i;
        p.stationId = stationId;
        p.priority = prioDist(gen);
        p.processTime = timeDist(gen);
        p.critical = critDist(gen);

        {
            std::lock_guard<std::mutex> lock(queueMutex);
            dataQueue.push(p);
        }

        {
            std::lock_guard<std::mutex> outLock(outputMutex);
            std::cout << "[STATION " << stationId << "] Отправлен пакет " << p.id
                      << " (priority=" << p.priority
                      << ", critical=" << (p.critical ? "yes" : "no")
                      << ", time=" << p.processTime << ")\n";
        }

        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
}

void run_energy_monitor() {
    std::vector<std::thread> stations;
    stations.reserve(10);
    for (int i = 1; i <= 10; ++i) {
        stations.emplace_back(station_thread, i, 5);
    }

    {
        std::lock_guard<std::mutex> lock(threadsMutex);
        for (int i = 0; i < BASE_HANDLERS; ++i) {
            serverThreads.emplace_back(server_worker, i + 1);
        }
    }

    std::thread monitor(load_monitor);

    for (auto& st : stations) {
        st.join();
    }

    stationsFinished = true;

    monitor.join();

    std::lock_guard<std::mutex> outLock(outputMutex);
    std::cout << "Все данные энергомониторинга обработаны.\n";
}