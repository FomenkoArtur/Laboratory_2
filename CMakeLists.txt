cmake_minimum_required(VERSION 3.20)
project(Laboratory2 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

add_executable(quantum_simulator
    src/quantum_simulator_main.cpp
    src/quantum_simulator.cpp
)

add_executable(energy_monitor
    src/energy_monitor_main.cpp
    src/energy_monitor.cpp
)

