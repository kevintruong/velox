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

#pragma once

#include <algorithm>
#include <utility>
#include <vector>

#include "velox/dwio/common/Statistics.h"
#include "velox/dwio/parquet/common/ParquetRuntimeStats.h"
#include "velox/dwio/parquet/reader/SemanticVersion.h"
#include "velox/dwio/parquet/thrift/ParquetThrift.h"
#include "velox/type/Filter.h"

namespace facebook::velox::parquet {

class ParquetData;

struct ParquetStatsContext : dwio::common::StatsContext {
 public:
  ParquetStatsContext() = default;

  ParquetStatsContext(const std::optional<SemanticVersion>& version)
      : parquetVersion(version) {}

  bool shouldIgnoreStatistics(thrift::Type type) const {
    if (!parquetVersion.has_value()) {
      return true;
    }
    return parquetVersion->shouldIgnoreStatistics(type);
  }

  // The column and filter are owned by the row reader and ScanSpec during both
  // metadata passes.
  void addBloomRangeFilter(
      const ParquetData& column,
      const common::BigintValuesUsingBloomFilter& filter) const {
    bloomRangeFilters_.emplace_back(&column, &filter);
  }

  void pruneBloomRanges(uint64_t* excluded, int32_t numRowGroups);

  bool bloomRangeMayMatch(
      const common::BigintValuesUsingBloomFilter& filter,
      int64_t min,
      int64_t max,
      uint32_t& groupProbesRemaining) {
    using Outcome = common::BigintValuesUsingBloomFilter::Outcome;
    const auto result = filter.probeInt64Range(
        min, max, std::min(groupProbesRemaining, bloomProbesRemaining_));
    groupProbesRemaining -= result.probes;
    bloomProbesRemaining_ -= result.probes;
    bloomRangePrunedRowGroups_ += result.outcome == Outcome::kNoMatch;
    bloomRangeBudgetFallbacks_ += result.outcome == Outcome::kBudgetExceeded;
    return result.outcome != Outcome::kNoMatch;
  }

  void addBloomRangeStatsTo(dwio::common::SplitStats& stats) const {
    if (bloomRangePrunedRowGroups_ > 0) {
      stats.accumulateStat(
          ParquetRuntimeStats::kBloomRangePrunedRowGroups,
          bloomRangePrunedRowGroups_);
    }
    if (bloomProbesRemaining_ < kBloomProbesPerSplit) {
      stats.accumulateStat(
          ParquetRuntimeStats::kBloomRangeProbedValues,
          kBloomProbesPerSplit - bloomProbesRemaining_);
    }
    if (bloomRangeCandidatesExamined_ > 0) {
      stats.accumulateStat(
          ParquetRuntimeStats::kBloomRangeExaminedCandidates,
          bloomRangeCandidatesExamined_);
    }
    if (bloomRangeBudgetFallbacks_ > 0) {
      stats.accumulateStat(
          ParquetRuntimeStats::kBloomRangeBudgetFallbacks,
          bloomRangeBudgetFallbacks_);
    }
  }

 private:
  // Provisional caps for benchmark comparison. The direct filters share the
  // row-group and split budgets.
  static constexpr uint32_t kBloomProbesPerRowGroup = 8;
  static constexpr uint32_t kBloomProbesPerSplit = 64;
  // One candidate examination per split probe slot, including ranges that
  // cannot be probed.
  static constexpr uint32_t kBloomRangeCandidatesPerSplit =
      kBloomProbesPerSplit;

  std::optional<SemanticVersion> parquetVersion;
  // Only the row reader's serial metadata pass updates the budget and totals.
  uint32_t bloomProbesRemaining_{kBloomProbesPerSplit};
  uint32_t bloomRangeCandidatesExamined_{0};
  int64_t bloomRangePrunedRowGroups_{0};
  int64_t bloomRangeBudgetFallbacks_{0};
  mutable std::vector<std::pair<
      const ParquetData*,
      const common::BigintValuesUsingBloomFilter*>>
      bloomRangeFilters_;
};

} // namespace facebook::velox::parquet
