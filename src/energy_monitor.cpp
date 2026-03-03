#include <iostream>
#include <thread>
#include <vector>
#include <queue>
#include <mutex>
#include <semaphore>
#include <chrono>
#include <random>
#include <atomic>

#include "energy_monitor.h"

// Пакет данных от станции мониторинга
struct DataPacket {
    int id;          // идентификатор пакета
    int stationId;   // станция-источник
    int priority;    // чем меньше, тем выше приоритет
    bool critical;   // критически важная информация
    int processTime; // "время" обработки в секундах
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

void server_worker(int id) {
    while (true) {
        DataPacket packet{};
        bool hasPacket = false;

        {
            std::lock_guard<std::mutex> lock(queueMutex);
            if (!dataQueue.empty()) {
                packet = dataQueue.top();
                dataQueue.pop();
                hasPacket = true;
            } else if (stationsFinished) {
                break;
            }
        }

        if (!hasPacket) {
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
            continue;
        }

        if (emergencyMode && !packet.critical && packet.priority > 1) {
            std::lock_guard<std::mutex> outLock(outputMutex);
            std::cout << "[SERVER " << id << "] Отброшен пакет " << packet.id
                      << " со станции " << packet.stationId
                      << " (priority=" << packet.priority
                      << ", critical=" << (packet.critical ? "yes" : "no") << ")\n";
            continue;
        }

        handlerSem.acquire();

        {
            std::lock_guard<std::mutex> outLock(outputMutex);
            std::cout << "[SERVER " << id << "] Обработка пакета " << packet.id
                      << " со станции " << packet.stationId
                      << " (priority=" << packet.priority
                      << ", critical=" << (packet.critical ? "yes" : "no")
                      << ", time=" << packet.processTime << ")\n";
        }

        std::this_thread::sleep_for(std::chrono::seconds(packet.processTime));

        {
            std::lock_guard<std::mutex> outLock(outputMutex);
            std::cout << "[SERVER " << id << "] Завершена обработка пакета "
                      << packet.id << "\n";
        }

        handlerSem.release();
    }
}

void load_monitor() {
    while (!stationsFinished || !dataQueue.empty()) {
        size_t size;
        {
            std::lock_guard<std::mutex> lock(queueMutex);
            size = dataQueue.size();
        }

        if (size > 8 && currentHandlers.load() < MAX_HANDLERS) {
            int old = currentHandlers.load();
            int diff = MAX_HANDLERS - old;
            currentHandlers.store(MAX_HANDLERS);
            handlerSem.release(diff);

            std::lock_guard<std::mutex> outLock(outputMutex);
            std::cout << "[ADAPT] Высокая нагрузка, включаем дополнительные обработчики. "
                         "Теперь их " << MAX_HANDLERS << ".\n";
        }

        if (size > 12 && !emergencyMode.load()) {
            emergencyMode.store(true);
            std::lock_guard<std::mutex> outLock(outputMutex);
            std::cout << "[EMERGENCY] Авария в энергосети. "
                         "Низкоприоритетные данные будут отбрасываться.\n";
        }

        std::this_thread::sleep_for(std::chrono::milliseconds(200));
    }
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

    std::thread monitor(load_monitor);

    std::vector<std::thread> servers;
    servers.reserve(3);
    for (int i = 0; i < 3; ++i) {
        servers.emplace_back(server_worker, i + 1);
    }

    for (auto& st : stations) {
        st.join();
    }

    stationsFinished = true;

    for (auto& sv : servers) {
        sv.join();
    }

    monitor.join();

    std::lock_guard<std::mutex> outLock(outputMutex);
    std::cout << "Все данные энергомониторинга обработаны.\n";
}

