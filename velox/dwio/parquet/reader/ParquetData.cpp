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

#include "velox/dwio/parquet/reader/ParquetData.h"

#include "velox/dwio/common/BufferedInput.h"
#include "velox/dwio/parquet/reader/ParquetStatsContext.h"

namespace facebook::velox::parquet {

std::unique_ptr<dwio::common::FormatData> ParquetParams::toFormatData(
    const std::shared_ptr<const dwio::common::TypeWithId>& type,
    const common::ScanSpec& /*scanSpec*/) {
  return std::make_unique<ParquetData>(
      type,
      metaData_,
      pool(),
      columnStats(type->id(), type->type()->kind()),
      sessionTimezone_);
}

void ParquetData::filterRowGroups(
    const common::ScanSpec& scanSpec,
    uint64_t /*rowsPerRowGroup*/,
    const dwio::common::StatsContext& writerContext,
    FilterRowGroupsResult& result) {
  const auto& parquetStatsContext =
      static_cast<const ParquetStatsContext&>(writerContext);
  if (type_->parquetType_.has_value() &&
      parquetStatsContext.shouldIgnoreStatistics(type_->parquetType_.value())) {
    return;
  }
  result.totalCount =
      std::max<int>(result.totalCount, fileMetaDataPtr_.numRowGroups());
  auto nwords = bits::nwords(result.totalCount);
  if (result.filterResult.size() < nwords) {
    result.filterResult.resize(nwords);
  }
  auto metadataFiltersStartIndex = result.metadataFilterResults.size();
  for (int i = 0; i < scanSpec.numMetadataFilters(); ++i) {
    result.metadataFilterResults.emplace_back(
        scanSpec.metadataFilterNodeAt(i), std::vector<uint64_t>(nwords));
  }
  const auto* filter = scanSpec.filter();
  const bool eligibleForBloomProbes = filter &&
      filter->kind() == common::FilterKind::kBigintValuesUsingBloomFilter &&
      maxRepeat_ == 0 && requestedIntegerKind_ &&
      Type::isIntegralKind(*requestedIntegerKind_) &&
      (type_->parquetType_ == thrift::Type::INT32 ||
       type_->parquetType_ == thrift::Type::INT64);
  if (eligibleForBloomProbes) {
    parquetStatsContext.addBloomRangeFilter(
        *this, *filter->as<common::BigintValuesUsingBloomFilter>());
  }
  if (filter || scanSpec.numMetadataFilters() > 0) {
    for (auto i = 0; i < fileMetaDataPtr_.numRowGroups(); ++i) {
      // Already excluded by another column or by the caller (e.g. row group
      // outside the split range, empty row group). Skip statistics build and
      // testFilter. The MetadataFilter::eval call ORs into filterResult, so
      // leaving the per-leaf metadata bits at 0 here is harmless: filterResult
      // already has the bit set.
      if (bits::isBitSet(result.filterResult.data(), i)) {
        continue;
      }
      if (filter && !rowGroupMatches(i, filter, eligibleForBloomProbes)) {
        bits::setBit(result.filterResult.data(), i);
        continue;
      }
      for (int j = 0; j < scanSpec.numMetadataFilters(); ++j) {
        auto* metadataFilter = scanSpec.metadataFilterAt(j);
        if (!rowGroupMatches(i, metadataFilter)) {
          bits::setBit(
              result.metadataFilterResults[metadataFiltersStartIndex + j]
                  .second.data(),
              i);
        }
      }
    }
  }
}

bool ParquetData::rowGroupMatches(
    uint32_t rowGroupId,
    const common::Filter* filter,
    bool preflightBloomStats) {
  if (!filter) {
    return true;
  }
  auto rowGroup = fileMetaDataPtr_.rowGroup(rowGroupId);
  assert(rowGroup.numColumns() != 0);

  auto columnChunk = rowGroup.columnChunk(type_->column());
  if (!columnChunk.hasStatistics()) {
    return true;
  }

  const auto& type = type_->type();
  if (preflightBloomStats) {
    const auto certificate = certifyBloomRange(columnChunk, rowGroup.numRows());
    if (!certificate.canUseStatistics) {
      return true;
    }
    if (certificate.range) {
      const auto& [min, max, mayHaveNull] = *certificate.range;
      if (mayHaveNull && filter->testNull()) {
        return true;
      }
      // This preserves the existing singleton and exact-companion checks.
      return filter->testInt64Range(min, max, mayHaveNull);
    }
  }

  auto columnStats = columnChunk.getColumnStatistics(
      type,
      rowGroup.numRows(),
      type_->convertedType_,
      type_->logicalType_,
      requestedIntegerKind_);
  return testFilter(filter, columnStats.get(), rowGroup.numRows(), type);
}

ParquetIntegerRangeCertificate ParquetData::certifyBloomRange(
    const ColumnChunkMetaDataPtr& chunk,
    int64_t numRows) const {
  return chunk.integerRangeForBloomPruning(
      *type_->type(),
      numRows,
      type_->convertedType_,
      type_->logicalType_,
      *requestedIntegerKind_);
}

bool ParquetData::rowGroupMayMatchBloomRange(
    int32_t rowGroupId,
    const common::BigintValuesUsingBloomFilter& filter,
    ParquetStatsContext& context,
    uint32_t& groupProbesRemaining) const {
  const auto group = fileMetaDataPtr_.rowGroup(rowGroupId);
  const auto range =
      certifyBloomRange(group.columnChunk(type_->column()), group.numRows())
          .range;
  return !range || range->min == range->max ||
      (range->mayHaveNull && filter.testNull()) ||
      context.bloomRangeMayMatch(
          filter, range->min, range->max, groupProbesRemaining);
}

void ParquetStatsContext::pruneBloomRanges(
    uint64_t* excluded,
    int32_t numRowGroups) {
  if (bloomRangeFilters_.empty()) {
    return;
  }
  bits::testUnsetBits(excluded, 0, numRowGroups, [&](int32_t i) {
    uint32_t groupProbesRemaining = kBloomProbesPerRowGroup;
    for (const auto& [column, filter] : bloomRangeFilters_) {
      // A non-singleton needs room for at least two probes. Charge for each
      // certificate examination even if it leads to zero Bloom lookups.
      if (bloomProbesRemaining_ < 2 ||
          bloomRangeCandidatesExamined_ == kBloomRangeCandidatesPerSplit) {
        ++bloomRangeBudgetFallbacks_;
        return false;
      }
      ++bloomRangeCandidatesExamined_;
      if (!column->rowGroupMayMatchBloomRange(
              i, *filter, *this, groupProbesRemaining)) {
        bits::setBit(excluded, i);
        break;
      }
    }
    return true;
  });
  bloomRangeFilters_.clear();
}

void ParquetData::enqueueRowGroup(
    uint32_t index,
    dwio::common::BufferedInput& input) {
  auto chunk = fileMetaDataPtr_.rowGroup(index).columnChunk(type_->column());
  streams_.resize(fileMetaDataPtr_.numRowGroups());
  VELOX_CHECK(
      chunk.hasMetadata(),
      "ColumnMetaData does not exist for schema Id ",
      type_->column());
  ;

  uint64_t chunkReadOffset = chunk.dataPageOffset();
  if (chunk.hasDictionaryPageOffset() && chunk.dictionaryPageOffset() >= 4) {
    // this assumes the data pages follow the dict pages directly.
    chunkReadOffset = chunk.dictionaryPageOffset();
  }

  auto id = dwio::common::StreamIdentifier(type_->column());
  streams_[index] = input.enqueue({chunkReadOffset, chunk.readSize()}, &id);
}

dwio::common::PositionProvider ParquetData::seekToRowGroup(int64_t index) {
  static std::vector<uint64_t> empty;
  VELOX_CHECK_LT(index, streams_.size());
  VELOX_CHECK(streams_[index], "Stream not enqueued for column");
  auto metadata = fileMetaDataPtr_.rowGroup(index).columnChunk(type_->column());
  reader_ = std::make_unique<PageReader>(
      std::move(streams_[index]),
      pool_,
      type_,
      metadata.compression(),
      metadata.totalCompressedSize(),
      stats_,
      sessionTimezone_);
  return dwio::common::PositionProvider(empty);
}

std::pair<int64_t, int64_t> ParquetData::getRowGroupRegion(
    uint32_t index) const {
  auto rowGroup = fileMetaDataPtr_.rowGroup(index);

  VELOX_CHECK_GT(rowGroup.numColumns(), 0);
  auto fileOffset = (rowGroup.hasFileOffset() && rowGroup.fileOffset() != 0)
      ? rowGroup.fileOffset()
      : rowGroup.columnChunk(0).hasDictionaryPageOffset()
      ? rowGroup.columnChunk(0).dictionaryPageOffset()
      : rowGroup.columnChunk(0).dataPageOffset();
  VELOX_CHECK_GT(fileOffset, 0);

  auto length = rowGroup.hasTotalCompressedSize()
      ? rowGroup.totalCompressedSize()
      : rowGroup.totalByteSize();

  return {fileOffset, length};
}

} // namespace facebook::velox::parquet
