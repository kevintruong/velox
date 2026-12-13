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

#include "velox/functions/prestosql/registration/RegistrationFunctions.h"
#include "velox/functions/sparksql/registration/Register.h"
#include "velox/functions/sparksql/tests/SparkFunctionBaseTest.h"

namespace facebook::velox::functions::sparksql::test {
namespace {

class CaseRegistrationTest : public SparkFunctionBaseTest {};

TEST_F(CaseRegistrationTest, nestedNullsFollowQueryConfig) {
  const auto input = makeRowVector(
      {makeArrayVectorFromJson<int64_t>({"[null]", "null", "[2]"}),
       makeArrayVectorFromJson<int64_t>({"[null]", "null", "[3]"}),
       makeArrayVectorFromJson<int64_t>({"[0]", "null", "[2]"})});
  const auto sql = "case c0 when c1 then 1 when c2 then 2 else 0 end";
  auto checkBothModes = [&] {
    setQueryConfig(core::QueryConfig::kSimpleCaseNestedNullsAsValues, "false");
    velox::test::assertEqualVectors(
        makeFlatVector<int64_t>({0, 0, 2}), evaluate(sql, input));
    setQueryConfig(core::QueryConfig::kSimpleCaseNestedNullsAsValues, "true");
    velox::test::assertEqualVectors(
        makeFlatVector<int64_t>({1, 0, 2}), evaluate(sql, input));
  };

  // The fixture registers Spark first. Re-register it after Presto to check
  // both orders with both dialects available in the same process.
  prestosql::registerAllScalarFunctions("presto.default.");
  checkBothModes();
  sparksql::registerFunctions();
  checkBothModes();
}

} // namespace
} // namespace facebook::velox::functions::sparksql::test
