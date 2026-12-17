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

#include <gtest/gtest.h>

#include <set>

#include "velox/core/Expressions.h"
#include "velox/expression/fuzzer/ArgValuesGenerators.h"
#include "velox/expression/fuzzer/ExpressionFuzzer.h"
#include "velox/functions/prestosql/registration/RegistrationFunctions.h"
#include "velox/functions/prestosql/types/QDigestRegistration.h"
#include "velox/functions/prestosql/types/QDigestType.h"
#include "velox/functions/prestosql/types/SetDigestRegistration.h"
#include "velox/functions/prestosql/types/SetDigestType.h"
#include "velox/functions/prestosql/types/TDigestRegistration.h"
#include "velox/functions/prestosql/types/TDigestType.h"
#include "velox/vector/DecodedVector.h"

namespace facebook::velox::fuzzer::test {
class ExpressionFuzzerUnitTest : public testing::Test {
 protected:
  static void SetUpTestCase() {
    registerTDigestType();
    registerQDigestType();
    registerSetDigestType();
    memory::MemoryManager::testingSetInstance(memory::MemoryManager::Options{});
  }

  uint32_t countLevelOfNesting(core::TypedExprPtr expression) {
    if (expression->inputs().empty()) {
      return 0;
    }

    uint32_t maxLevelOfNesting = 1;
    for (const auto& child : expression->inputs()) {
      maxLevelOfNesting =
          std::max(maxLevelOfNesting, 1 + countLevelOfNesting(child));
    }
    return maxLevelOfNesting;
  }

  TypePtr randomType(FuzzerGenerator& seed) {
    static std::vector<TypePtr> kSupportedTypes{
        BOOLEAN(),
        TINYINT(),
        SMALLINT(),
        INTEGER(),
        BIGINT(),
        REAL(),
        DOUBLE(),
        TIMESTAMP(),
        DATE(),
        INTERVAL_DAY_TIME(),
        TDIGEST(DOUBLE()),
        QDIGEST(DOUBLE()),
        QDIGEST(BIGINT()),
        QDIGEST(REAL()),
        SETDIGEST()};
    auto index = folly::Random::rand32(kSupportedTypes.size(), seed);
    return kSupportedTypes[index];
  }
  std::shared_ptr<memory::MemoryPool> pool{
      memory::memoryManager()->addLeafPool()};

  std::shared_ptr<VectorFuzzer> vectorfuzzer{
      std::make_shared<VectorFuzzer>(VectorFuzzer::Options{}, pool.get())};
};

namespace {
auto makeOptionsWithMaxLevelNesting(int32_t value) {
  ExpressionFuzzer::Options options;
  options.maxLevelOfNesting = value;
  return options;
}
} // namespace
TEST_F(ExpressionFuzzerUnitTest, restrictedLevelOfNesting) {
  velox::functions::prestosql::registerAllScalarFunctions();
  FuzzerGenerator seed{0};

  auto testLevelOfNesting = [&](int32_t maxLevelOfNesting) {
    ExpressionFuzzer fuzzer{
        velox::getFunctionSignatures(),
        0,
        vectorfuzzer,
        makeOptionsWithMaxLevelNesting(maxLevelOfNesting),
    };

    for (int i = 0; i < 5000; ++i) {
      auto expression = fuzzer.fuzzExpression().expressions[0];
      EXPECT_LE(countLevelOfNesting(expression), std::max(1, maxLevelOfNesting))
          << fmt::format(
                 "Expression {} exceeds max level of nesting {} (original {})",
                 expression->toString(),
                 std::max(1, maxLevelOfNesting),
                 maxLevelOfNesting);
    }
  };

  testLevelOfNesting(10);

  testLevelOfNesting(5);

  testLevelOfNesting(2);

  testLevelOfNesting(1);

  testLevelOfNesting(0);

  testLevelOfNesting(-1);
}

TEST_F(ExpressionFuzzerUnitTest, reproduceExpressionWithSeed) {
  velox::functions::prestosql::registerAllScalarFunctions();

  // Generate 10 random expressions with the same seed twice and verify they are
  // the same.
  auto generateExpressions = [&]() {
    std::vector<std::string> firstGeneration;
    FuzzerGenerator seed{7654321};
    ExpressionFuzzer fuzzer{
        velox::getFunctionSignatures(),
        1234567,
        vectorfuzzer,
        makeOptionsWithMaxLevelNesting(5)};
    for (auto i = 0; i < 10; ++i) {
      firstGeneration.push_back(
          fuzzer.fuzzExpression().expressions[0]->toString());
    }
    return firstGeneration;
  };

  auto firstGeneration = generateExpressions();
  auto secondGeneration = generateExpressions();
  VELOX_CHECK_EQ(firstGeneration.size(), 10);
  VELOX_CHECK_EQ(secondGeneration.size(), 10);
  for (auto i = 0; i < 10; ++i) {
    VELOX_CHECK_EQ(firstGeneration[i], secondGeneration[i]);
  }
}

TEST_F(ExpressionFuzzerUnitTest, likePatternBudget) {
  functions::prestosql::registerAllScalarFunctions();
  auto options = vectorfuzzer->getOptions();
  options.nullRatio = 0.2;
  vectorfuzzer->setOptions(options);
  vectorfuzzer->reSeed(7824);
  for (const auto limit : {0, 1, 2, 3, 100}) {
    SCOPED_TRACE(limit);
    ExpressionFuzzer fuzzer{
        {{"like", getFunctionSignatures("like")}},
        7824,
        vectorfuzzer,
        std::nullopt,
        {},
        {{"like", std::make_shared<LikeArgValuesGenerator>(limit)}}};
    std::set<size_t> dynamicArities;
    bool sawLiteral = false;
    bool sawNull = false;
    bool sawMultipleKeys = false;
    std::set<std::string> escapes;
    for (int i = 0; i < 50; ++i) {
      auto data = fuzzer.fuzzExpressions(ROW({BOOLEAN()}));
      const auto& args = data.expressions[0]->inputs();
      ASSERT_TRUE(args.size() == 2 || args.size() == 3);
      if (args[1]->isConstantKind()) {
        sawLiteral = true;
        if (args.size() == 3) {
          EXPECT_TRUE(args[2]->isConstantKind());
        }
        continue;
      }

      // LikeGeneric retains (pattern, escape) keys across input batches.
      ASSERT_GT(limit, 0);
      dynamicArities.insert(args.size());
      std::set<std::pair<std::string, std::string>> keys;
      for (int batch = 0; batch < 2; ++batch) {
        auto input = vectorfuzzer->fuzzInputRow(
            data.inputType, data.customInputGenerators);
        const auto column = [&](size_t index) {
          auto field = core::TypedExprs::asFieldAccess(args[index]);
          VELOX_CHECK_NOT_NULL(field);
          return input->childAt(field->name());
        };
        DecodedVector pattern(*column(1));
        std::optional<DecodedVector> escape;
        if (args.size() == 3) {
          escape.emplace(*column(2));
        }
        for (int row = 0; row < input->size(); ++row) {
          if (pattern.isNullAt(row) || (escape && escape->isNullAt(row))) {
            sawNull = true;
            continue;
          }
          auto value = escape ? escape->valueAt<StringView>(row).str() : "";
          if (escape) {
            ASSERT_EQ(value.size(), 1);
            escapes.insert(value);
          }
          keys.emplace(pattern.valueAt<StringView>(row).str(), value);
        }
      }
      ASSERT_LE(keys.size(), limit);
      sawMultipleKeys |= keys.size() > 1;
    }
    EXPECT_TRUE(sawLiteral);
    EXPECT_EQ(sawNull, limit > 0);
    EXPECT_EQ(sawMultipleKeys, limit > 1);
    if (limit > 1) {
      EXPECT_GT(escapes.size(), 1);
    }
    EXPECT_EQ(dynamicArities.size(), limit == 0 ? 0 : 2);
  }
}

TEST_F(ExpressionFuzzerUnitTest, likeInMapFilter) {
  functions::prestosql::registerAllScalarFunctions();
  // Force the lambda from #7824. Its arguments come from map entries and
  // cannot be bounded by a top-level input column generator.
  auto signature = exec::FunctionSignatureBuilder()
                       .returnType("map(varchar,varchar)")
                       .argumentType("map(varchar,varchar)")
                       .argumentType("function(varchar,varchar,boolean)")
                       .build();
  ExpressionFuzzer::Options options;
  options.enableComplexTypes = true;
  options.maxLevelOfNesting = 1;
  ExpressionFuzzer fuzzer{
      {{"map_filter", {signature.get()}},
       {"like", getFunctionSignatures("like")}},
      7824,
      vectorfuzzer,
      options,
      {},
      {{"like", std::make_shared<LikeArgValuesGenerator>(2)}}};
  auto data = fuzzer.fuzzExpressions(ROW({MAP(VARCHAR(), VARCHAR())}));
  const auto& args = data.expressions[0]->inputs();
  ASSERT_EQ(args.size(), 2);
  auto lambda = core::TypedExprs::asLambda(args[1]);
  ASSERT_NE(lambda, nullptr);
  auto body =
      std::dynamic_pointer_cast<const core::CallTypedExpr>(lambda->body());
  ASSERT_NE(body, nullptr);
  ASSERT_EQ(body->name(), "like");
  EXPECT_TRUE(body->inputs()[0]->isFieldAccessKind());
  EXPECT_TRUE(body->inputs()[1]->isConstantKind());
}

TEST_F(ExpressionFuzzerUnitTest, exprBank) {
  velox::functions::prestosql::registerAllScalarFunctions();
  FuzzerGenerator seed{0};
  int32_t maxLevelOfNesting = 10;
  {
    ExpressionFuzzer fuzzer{
        velox::getFunctionSignatures(),
        0,
        vectorfuzzer,
        makeOptionsWithMaxLevelNesting(maxLevelOfNesting)};
    ExprBank exprBank(seed, maxLevelOfNesting);
    for (int i = 0; i < 5000; ++i) {
      auto expression = fuzzer.fuzzExpression().expressions[0];
      // Verify that if there is a single expression then it is returned
      // successfully.
      exprBank.insert(expression);
      auto returned =
          exprBank.getRandomExpression(expression->type(), maxLevelOfNesting);
      EXPECT_EQ(expression, returned);
      // Verify that if no expressions exist below a max level then no
      // expression is returned.
      if (countLevelOfNesting(expression) > 0) {
        returned = exprBank.getRandomExpression(
            expression->type(), countLevelOfNesting(expression) - 1);
        EXPECT_TRUE(!returned);
      }
      exprBank.reset();
    }
  }

  {
    // Verify that randomly selected expressions do not exceed the requested max
    // nesting level.
    ExpressionFuzzer fuzzer{
        velox::getFunctionSignatures(),
        0,
        vectorfuzzer,
        makeOptionsWithMaxLevelNesting(maxLevelOfNesting)};
    ExprBank exprBank(seed, maxLevelOfNesting);
    for (int i = 0; i < 1000; ++i) {
      auto expression = fuzzer.fuzzExpression().expressions[0];
      exprBank.insert(expression);
    }

    auto testLevelOfNesting = [&](int32_t requestedLevelOfNesting) {
      for (int i = 0; i < 5000; ++i) {
        auto returnType = randomType(seed);
        auto returned =
            exprBank.getRandomExpression(returnType, requestedLevelOfNesting);
        if (!returned) {
          continue;
        }
        EXPECT_LE(countLevelOfNesting(returned), requestedLevelOfNesting)
            << fmt::format(
                   "Expression {} exceeds max level of nesting {}",
                   returned->toString(),
                   requestedLevelOfNesting);
      }
    };
    testLevelOfNesting(10);
    testLevelOfNesting(5);
    testLevelOfNesting(2);
    testLevelOfNesting(1);
  }
}

} // namespace facebook::velox::fuzzer::test
