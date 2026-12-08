/**
 * constants.h
 * Defines project-level constants and potentially helper functions.
 */
#pragma once

#include <string_view>

inline constexpr std::string_view MASTER_HOST = "localhost:8000";
inline constexpr std::string_view INTERMEDIATE_SUB_DIR = ".intermediate";
inline constexpr unsigned long RPC_TIMEOUT_MS = 3000;
inline constexpr unsigned long PROGRESS_PERIOD_MS = 1000;
inline constexpr unsigned long LOWER_HB_MS = 500;
inline constexpr unsigned long UPPER_HB_MS = 750;
inline constexpr unsigned long WORKER_RECONNECT_MS = 1000;
inline constexpr unsigned long DEFAULT_TASK_TIMEOUT_MS = 10000;
