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

#include <string_view>
#include <utility>

#include "velox/common/base/RuntimeMetrics.h"

namespace facebook::velox::parquet {

/// Names and descriptors for Parquet-specific runtime metrics.
struct ParquetRuntimeStats {
  /// Time spent loading Parquet pages in nanoseconds.
  inline static constexpr std::string_view kPageLoadTimeNs =
      "pageLoadTimeNanos";

  /// Describes the page-load-time runtime metric.
  inline static constexpr std::pair<std::string_view, RuntimeCounter::Unit>
      kPageLoadTimeNsMetric = {kPageLoadTimeNs, RuntimeCounter::Unit::kNanos};

  /// Estimated memory used by the deserialized Parquet footer in bytes.
  inline static constexpr std::string_view kFooterEstimatedBytes =
      "footerEstimatedBytes";

  /// Describes the estimated-footer-memory runtime metric.
  inline static constexpr std::pair<std::string_view, RuntimeCounter::Unit>
      kFooterEstimatedBytesMetric = {
          kFooterEstimatedBytes,
          RuntimeCounter::Unit::kBytes};

  /// Row groups rejected by bounded Bloom range probes.
  inline static constexpr std::pair<std::string_view, RuntimeCounter::Unit>
      kBloomRangePrunedRowGroups = {
          "bloomRangePrunedRowGroups",
          RuntimeCounter::Unit::kNone};

  /// Values tested by bounded Bloom range probes, including early hits.
  inline static constexpr std::pair<std::string_view, RuntimeCounter::Unit>
      kBloomRangeProbedValues = {
          "bloomRangeProbedValues",
          RuntimeCounter::Unit::kNone};

  /// Row group and filter pairs whose bounds were checked in the probe pass.
  inline static constexpr std::pair<std::string_view, RuntimeCounter::Unit>
      kBloomRangeExaminedCandidates = {
          "bloomRangeExaminedCandidates",
          RuntimeCounter::Unit::kNone};

  /// One per certified non-singleton that could not fit the available probes,
  /// plus one if the pass stops with candidates remaining because it reached
  /// the examination cap or has fewer than two split probes left.
  inline static constexpr std::pair<std::string_view, RuntimeCounter::Unit>
      kBloomRangeBudgetFallbacks = {
          "bloomRangeBudgetFallbacks",
          RuntimeCounter::Unit::kNone};
};

} // namespace facebook::velox::parquet
