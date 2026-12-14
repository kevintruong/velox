/*
 * Copyright (c) Facebook, Inc. and its affiliates.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
#include "duckdb/parser/parsed_expression.hpp"
#include "duckdb/parser/parser.hpp"

int main() {
  // DuckDB copies a simple CASE subject into each WHEN. A copied explicit
  // comparison must remain distinguishable from a generated comparison.
  auto expressions = duckdb::Parser::ParseExpressionList("x = 1");
  const auto& comparison = expressions.front();
  return comparison->query_location == duckdb::DConstants::INVALID_INDEX ||
      comparison->Copy()->query_location != comparison->query_location;
}
