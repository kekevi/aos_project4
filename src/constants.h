/**
 * constants.h
 * Defines project-level constants and potentially helper functions.
 */
#pragma once

#include <string_view>

inline constexpr std::string_view MASTER_HOST = "localhost:8000";
inline constexpr std::string_view INTERMEDIATE_DIR = "./tmp";
inline constexpr unsigned long PROGRESS_PERIOD = 1000;
inline constexpr unsigned long LOWER_HB_MS = 500;
inline constexpr unsigned long UPPER_HB_MS = 750;