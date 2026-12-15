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

# FetchContent can rerun the patch step on a tree with an older subset of
# patches. Skip only patches that already apply in reverse.
foreach(patch IN ITEMS remove-ccache.patch re2.patch ../../../scripts/setup-duckdb.patch)
  set(patch_file "${CMAKE_CURRENT_LIST_DIR}/${patch}")
  execute_process(
    COMMAND git apply --reverse --check "${patch_file}"
    RESULT_VARIABLE reverse_result
    ERROR_QUIET
  )
  if(NOT reverse_result EQUAL 0)
    execute_process(COMMAND git apply "${patch_file}" COMMAND_ERROR_IS_FATAL ANY)
  endif()
endforeach()
