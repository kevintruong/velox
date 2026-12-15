# Copyright (c) Facebook, Inc. and its affiliates.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
cmake_minimum_required(VERSION 3.28)
project(CheckDuckDB LANGUAGES CXX)

find_package(Threads QUIET)
find_package(DuckDB QUIET)
if(NOT TARGET duckdb_static OR (CMAKE_CROSSCOMPILING AND NOT CMAKE_CROSSCOMPILING_EMULATOR))
  # Let try_compile report a failed check instead of aborting AUTO discovery.
  add_custom_target(check_locations ALL COMMAND ${CMAKE_COMMAND} -E false)
  return()
endif()

add_executable(check_duckdb CheckDuckDB.cpp)
target_compile_features(check_duckdb PRIVATE cxx_std_20)
target_include_directories(check_duckdb PRIVATE ${DuckDB_INCLUDE_DIRS})
target_link_libraries(check_duckdb PRIVATE duckdb_static)
add_custom_target(check_locations ALL COMMAND check_duckdb)
