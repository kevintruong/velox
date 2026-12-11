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

#include "velox/dwio/parquet/reader/Metadata.h"

#include <gtest/gtest.h>
#include <limits>
#include <tuple>
#include "velox/dwio/parquet/thrift/ParquetThrift.h"

namespace facebook::velox::parquet {

namespace {

// Long enough to defeat the small-string optimization on libstdc++,
// libc++, and MSVC, so heap accounting is exercised.
const std::string kLongString(64, 'x');

size_t estimateColumnSize(const thrift::ColumnChunk& column) {
  return ColumnChunkMetaDataPtr(&column).estimateColumnMetadataSize();
}

size_t estimateFileSize(const thrift::FileMetaData& metadata) {
  return FileMetaDataPtr(&metadata).estimateFileMetadataSize();
}

template <typename T>
std::string integerStat(T value) {
  return std::string(reinterpret_cast<const char*>(&value), sizeof(value));
}

template <typename T>
thrift::ColumnChunk integerColumn(thrift::Type physicalType, T min, T max) {
  thrift::ColumnChunk column;
  auto& metadata = column.meta_data().ensure();
  metadata.type() = physicalType;
  auto& stats = metadata.statistics().ensure();
  stats.min_value() = integerStat(min);
  stats.max_value() = integerStat(max);
  stats.null_count() = 0;
  return column;
}

thrift::LogicalType integerAnnotation(int8_t width, bool isSigned) {
  thrift::IntType integer;
  integer.bitWidth() = width;
  integer.isSigned() = isSigned;
  thrift::LogicalType logicalType;
  logicalType.set_INTEGER(integer);
  return logicalType;
}

void expectIntegerRange(
    const std::optional<ParquetIntegerRange>& range,
    int64_t min,
    int64_t max,
    bool mayHaveNull = false) {
  ASSERT_TRUE(range.has_value());
  EXPECT_EQ(range->min, min);
  EXPECT_EQ(range->max, max);
  EXPECT_EQ(range->mayHaveNull, mayHaveNull);
}

} // namespace

TEST(MetadataTest, integerRangeSignedPhysicalWidths) {
  const auto int32Min = std::numeric_limits<int32_t>::min();
  const auto int32Max = std::numeric_limits<int32_t>::max();
  const auto int64Min = std::numeric_limits<int64_t>::min();
  const auto int64Max = std::numeric_limits<int64_t>::max();
  auto int32Column = integerColumn(thrift::Type::INT32, int32Min, int32Max);
  auto int64Column = integerColumn(thrift::Type::INT64, int64Min, int64Max);
  const ColumnChunkMetaDataPtr int32Range(&int32Column);
  const ColumnChunkMetaDataPtr int64Range(&int64Column);
  expectIntegerRange(
      int32Range
          .integerRangeForBloomPruning(
              *INTEGER(), 2, std::nullopt, std::nullopt, TypeKind::BIGINT)
          .range,
      int32Min,
      int32Max);
  expectIntegerRange(
      int64Range
          .integerRangeForBloomPruning(
              *BIGINT(),
              2,
              thrift::ConvertedType::INT_64,
              integerAnnotation(64, true),
              TypeKind::BIGINT)
          .range,
      int64Min,
      int64Max);
  EXPECT_FALSE(
      int32Range
          .integerRangeForBloomPruning(
              *INTEGER(), 2, std::nullopt, std::nullopt, TypeKind::SMALLINT)
          .range);

  auto& stats = *int32Column.meta_data()->statistics();
  stats.min_value() = integerStat<int32_t>(-129);
  stats.max_value() = integerStat<int32_t>(128);
  expectIntegerRange(
      int32Range
          .integerRangeForBloomPruning(
              *INTEGER(), 2, std::nullopt, std::nullopt, TypeKind::SMALLINT)
          .range,
      -129,
      128);
}

TEST(MetadataTest, integerRangeHonorsSignedAnnotations) {
  for (const auto& [width, converted, fileType, min, max] :
       {std::tuple{
            8,
            thrift::ConvertedType::INT_8,
            TypePtr(TINYINT()),
            int32_t{-128},
            int32_t{127}},
        std::tuple{
            16,
            thrift::ConvertedType::INT_16,
            TypePtr(SMALLINT()),
            int32_t{-32768},
            int32_t{32767}},
        std::tuple{
            32,
            thrift::ConvertedType::INT_32,
            TypePtr(INTEGER()),
            std::numeric_limits<int32_t>::min(),
            std::numeric_limits<int32_t>::max()}}) {
    SCOPED_TRACE(width);
    auto column = integerColumn(thrift::Type::INT32, min, max);
    const ColumnChunkMetaDataPtr metadata(&column);
    expectIntegerRange(
        metadata
            .integerRangeForBloomPruning(
                *fileType,
                2,
                converted,
                integerAnnotation(width, true),
                TypeKind::BIGINT)
            .range,
        min,
        max);
    expectIntegerRange(
        metadata
            .integerRangeForBloomPruning(
                *INTEGER(),
                2,
                std::nullopt,
                integerAnnotation(width, true),
                TypeKind::BIGINT)
            .range,
        min,
        max);
    if (width < 32) {
      auto& stats = *column.meta_data()->statistics();
      stats.min_value() = integerStat(min - 1);
      EXPECT_FALSE(
          metadata
              .integerRangeForBloomPruning(
                  *fileType, 2, converted, std::nullopt, TypeKind::BIGINT)
              .range);
      stats.min_value() = integerStat(min);
      stats.max_value() = integerStat(max + 1);
      EXPECT_FALSE(
          metadata
              .integerRangeForBloomPruning(
                  *fileType, 2, converted, std::nullopt, TypeKind::BIGINT)
              .range);
    }
  }
}

TEST(MetadataTest, integerRangeUnsignedProjection) {
  for (const auto& [width, converted, fileType, signedMax, unsignedMax] :
       {std::tuple{
            8,
            thrift::ConvertedType::UINT_8,
            TypePtr(TINYINT()),
            int32_t{127},
            int32_t{255}},
        std::tuple{
            16,
            thrift::ConvertedType::UINT_16,
            TypePtr(SMALLINT()),
            int32_t{32767},
            int32_t{65535}}}) {
    SCOPED_TRACE(width);
    const auto logicalType = integerAnnotation(width, false);
    auto column = integerColumn(thrift::Type::INT32, signedMax - 1, signedMax);
    const ColumnChunkMetaDataPtr metadata(&column);
    expectIntegerRange(
        metadata
            .integerRangeForBloomPruning(
                *fileType, 2, converted, std::nullopt, fileType->kind())
            .range,
        signedMax - 1,
        signedMax);

    auto& stats = *column.meta_data()->statistics();
    stats.max_value() = integerStat(signedMax + 1);
    EXPECT_FALSE(metadata
                     .integerRangeForBloomPruning(
                         *fileType, 2, converted, logicalType, fileType->kind())
                     .range);
    stats.max_value() = integerStat(unsignedMax);
    expectIntegerRange(
        metadata
            .integerRangeForBloomPruning(
                *fileType, 2, converted, logicalType, TypeKind::INTEGER)
            .range,
        signedMax - 1,
        unsignedMax);
    expectIntegerRange(
        metadata
            .integerRangeForBloomPruning(
                *INTEGER(), 2, std::nullopt, logicalType, TypeKind::INTEGER)
            .range,
        signedMax - 1,
        unsignedMax);
    stats.min() = *stats.min_value();
    stats.max() = *stats.max_value();
    stats.min_value().reset();
    stats.max_value().reset();
    expectIntegerRange(
        metadata
            .integerRangeForBloomPruning(
                *fileType, 2, converted, std::nullopt, TypeKind::BIGINT)
            .range,
        signedMax - 1,
        unsignedMax);
    stats.max_value() = integerStat<int64_t>(unsignedMax);
    EXPECT_FALSE(
        metadata
            .integerRangeForBloomPruning(
                *fileType, 2, converted, logicalType, TypeKind::INTEGER)
            .range);
    stats.min_value() = integerStat<int32_t>(-1);
    stats.max_value() = integerStat(unsignedMax);
    EXPECT_FALSE(
        metadata
            .integerRangeForBloomPruning(
                *fileType, 2, converted, logicalType, TypeKind::INTEGER)
            .range);
    stats.min_value() = integerStat<int32_t>(0);
    stats.max_value() = integerStat(unsignedMax + 1);
    EXPECT_FALSE(
        metadata
            .integerRangeForBloomPruning(
                *fileType, 2, converted, logicalType, TypeKind::INTEGER)
            .range);
  }
}

TEST(MetadataTest, integerRangePrefersModernBoundsToLegacyBounds) {
  auto column = integerColumn(thrift::Type::INT32, int32_t{-12}, int32_t{13});
  const ColumnChunkMetaDataPtr metadata(&column);
  auto range = [&]() {
    return metadata
        .integerRangeForBloomPruning(
            *TINYINT(),
            2,
            thrift::ConvertedType::INT_8,
            std::nullopt,
            TypeKind::TINYINT)
        .range;
  };
  auto& stats = *column.meta_data()->statistics();
  stats.min() = integerStat<int32_t>(-20);
  stats.max() = integerStat<int32_t>(21);
  expectIntegerRange(range(), -12, 13);

  stats.min_value().reset();
  expectIntegerRange(range(), -20, 13);
  stats.max_value().reset();
  expectIntegerRange(range(), -20, 21);

  stats.max() = integerStat<int8_t>(21);
  EXPECT_FALSE(range());
  stats.max() = integerStat<int32_t>(21);
  stats.min_value() = "";
  EXPECT_FALSE(range());
}

TEST(MetadataTest, integerRangeRejectsMissingMalformedOrReversedBounds) {
  thrift::ColumnChunk column;
  const ColumnChunkMetaDataPtr metadata(&column);
  auto range = [&]() {
    return metadata
        .integerRangeForBloomPruning(
            *BIGINT(), 2, std::nullopt, std::nullopt, TypeKind::BIGINT)
        .range;
  };
  EXPECT_FALSE(range());
  column.meta_data().ensure().type() = thrift::Type::INT64;
  EXPECT_FALSE(range());
  auto& stats = column.meta_data()->statistics().ensure();
  stats.min_value() = integerStat<int64_t>(10);
  EXPECT_FALSE(range());
  stats.max_value() = integerStat<int64_t>(9);
  EXPECT_FALSE(range());
  stats.max_value() = integerStat<int32_t>(11);
  EXPECT_FALSE(range());
  stats.max_value() = integerStat<int64_t>(11) + 'x';
  EXPECT_FALSE(range());
  stats.max_value() = integerStat<int64_t>(11);
  stats.min_value().reset();
  EXPECT_FALSE(range());
}

TEST(MetadataTest, integerRangeRejectsUnsupportedOrConflictingTypes) {
  auto column = integerColumn(thrift::Type::INT32, int32_t{3}, int32_t{7});
  const ColumnChunkMetaDataPtr metadata(&column);
  auto range = [&](const Type& fileType,
                   std::optional<thrift::ConvertedType> converted,
                   const std::optional<thrift::LogicalType>& logical,
                   TypeKind requested = TypeKind::BIGINT) {
    return metadata
        .integerRangeForBloomPruning(fileType, 2, converted, logical, requested)
        .range;
  };
  EXPECT_FALSE(range(
      *TINYINT(), thrift::ConvertedType::INT_8, integerAnnotation(8, false)));
  EXPECT_FALSE(range(
      *TINYINT(), thrift::ConvertedType::UINT_8, integerAnnotation(16, false)));
  EXPECT_FALSE(range(*INTEGER(), thrift::ConvertedType::DATE, std::nullopt));
  EXPECT_FALSE(range(*INTEGER(), std::nullopt, integerAnnotation(32, false)));
  EXPECT_FALSE(range(*INTEGER(), std::nullopt, integerAnnotation(24, true)));
  EXPECT_FALSE(range(*BIGINT(), thrift::ConvertedType::INT_64, std::nullopt));
  thrift::LogicalType date;
  date.set_DATE(thrift::DateType{});
  EXPECT_FALSE(range(*INTEGER(), std::nullopt, date));
  EXPECT_FALSE(range(*DATE(), std::nullopt, std::nullopt));
  EXPECT_FALSE(range(*INTEGER(), std::nullopt, std::nullopt, TypeKind::DOUBLE));
  column.meta_data()->type() = thrift::Type::FLOAT;
  EXPECT_FALSE(range(*INTEGER(), std::nullopt, std::nullopt));
  column = integerColumn(thrift::Type::INT64, int64_t{3}, int64_t{7});
  EXPECT_FALSE(range(*DECIMAL(10, 2), std::nullopt, std::nullopt));
  EXPECT_FALSE(range(*BIGINT(), std::nullopt, std::nullopt, TypeKind::INTEGER));
}

TEST(MetadataTest, integerRangeValidatesNullCount) {
  auto column = integerColumn(thrift::Type::INT32, int32_t{0}, int32_t{1});
  const ColumnChunkMetaDataPtr metadata(&column);
  auto range = [&](int64_t numRows) {
    return metadata
        .integerRangeForBloomPruning(
            *INTEGER(), numRows, std::nullopt, std::nullopt, TypeKind::INTEGER)
        .range;
  };
  auto& stats = *column.meta_data()->statistics();
  EXPECT_FALSE(range(0));
  EXPECT_FALSE(range(-1));
  stats.null_count() = -1;
  EXPECT_FALSE(range(2));
  stats.null_count() = 3;
  EXPECT_FALSE(range(2));
  stats.null_count() = 2;
  EXPECT_FALSE(range(2));
  stats.null_count() = 1;
  expectIntegerRange(range(2), 0, 1, true);
  stats.null_count().reset();
  expectIntegerRange(range(2), 0, 1, true);
}

// An empty ColumnChunk has no heap-backed payloads; the estimate must
// equal sizeof(thrift::ColumnChunk) and never double-count inline
// sub-structs like ColumnMetaData or ColumnCryptoMetaData.
TEST(MetadataTest, emptyColumnChunkIsSizeofOnly) {
  thrift::ColumnChunk column;
  EXPECT_EQ(estimateColumnSize(column), sizeof(thrift::ColumnChunk));
}

// file_path is a heap-allocated string on ColumnChunk; setting it must
// add exactly the string capacity.
TEST(MetadataTest, columnChunkAccountsFilePath) {
  thrift::ColumnChunk column;
  column.file_path() = kLongString;
  EXPECT_EQ(
      estimateColumnSize(column),
      sizeof(thrift::ColumnChunk) + column.file_path()->capacity());
}

// SSO strings live inline in the std::string object, which is already
// covered by sizeof(ColumnChunk). The estimator must not add their
// capacity on top.
TEST(MetadataTest, columnChunkSkipsSsoFilePath) {
  thrift::ColumnChunk column;
  // Short string fits in SSO buffer on all supported standard libraries.
  column.file_path() = "short";
  EXPECT_EQ(estimateColumnSize(column), sizeof(thrift::ColumnChunk));
}

// encrypted_column_metadata is a heap-allocated string on ColumnChunk.
TEST(MetadataTest, columnChunkAccountsEncryptedColumnMetadata) {
  thrift::ColumnChunk column;
  column.encrypted_column_metadata() = kLongString;
  EXPECT_EQ(
      estimateColumnSize(column),
      sizeof(thrift::ColumnChunk) +
          column.encrypted_column_metadata()->capacity());
}

// meta_data.encodings is a heap-allocated vector; each element is a
// fixed-size enum.
TEST(MetadataTest, columnChunkAccountsEncodings) {
  thrift::ColumnChunk column;
  column.meta_data().ensure().encodings()->push_back(thrift::Encoding::PLAIN);
  column.meta_data()->encodings()->push_back(thrift::Encoding::RLE);
  EXPECT_EQ(
      estimateColumnSize(column),
      sizeof(thrift::ColumnChunk) + 2 * sizeof(thrift::Encoding));
}

// meta_data.path_in_schema is a heap-allocated vector of strings; the
// vector buffer plus the heap part of each string must be counted.
TEST(MetadataTest, columnChunkAccountsPathInSchema) {
  thrift::ColumnChunk column;
  column.meta_data().ensure().path_in_schema()->push_back(kLongString);
  column.meta_data()->path_in_schema()->push_back(kLongString);
  size_t expected = sizeof(thrift::ColumnChunk) +
      column.meta_data()->path_in_schema()->size() * sizeof(std::string);
  for (const auto& path : *column.meta_data()->path_in_schema()) {
    expected += path.capacity();
  }
  EXPECT_EQ(estimateColumnSize(column), expected);
}

// meta_data.key_value_metadata: each KeyValue holds two heap strings.
TEST(MetadataTest, columnChunkAccountsKeyValueMetadata) {
  thrift::ColumnChunk column;
  thrift::KeyValue kv;
  kv.key() = kLongString;
  kv.value() = kLongString;
  column.meta_data().ensure().key_value_metadata().ensure().push_back(kv);
  const auto& keyValueMetadata = *column.meta_data()->key_value_metadata();
  size_t expected = sizeof(thrift::ColumnChunk) +
      keyValueMetadata.size() * sizeof(thrift::KeyValue) +
      keyValueMetadata[0].key()->capacity() +
      keyValueMetadata[0].value()->capacity();
  EXPECT_EQ(estimateColumnSize(column), expected);
}

// Statistics is an optional member of ColumnMetaData; only its heap-backed
// min/max strings should be added. The struct itself must not be
// double-counted on top of sizeof(ColumnChunk).
TEST(MetadataTest, columnChunkAccountsStatisticsHeapOnly) {
  thrift::ColumnChunk column;
  auto& stats = column.meta_data().ensure().statistics().ensure();
  stats.min() = kLongString;
  stats.max() = kLongString;
  stats.min_value() = kLongString;
  stats.max_value() = kLongString;
  size_t expected = sizeof(thrift::ColumnChunk) + stats.min()->capacity() +
      stats.max()->capacity() + stats.min_value()->capacity() +
      stats.max_value()->capacity();
  EXPECT_EQ(estimateColumnSize(column), expected);
}

// Statistics with no isset must contribute nothing beyond sizeof(CC).
TEST(MetadataTest, columnChunkSkipsStatisticsWhenNotSet) {
  thrift::ColumnChunk column;
  EXPECT_EQ(estimateColumnSize(column), sizeof(thrift::ColumnChunk));
}

// An empty FileMetaData estimate must equal sizeof(thrift::FileMetaData)
// and never double-count inline sub-structs.
TEST(MetadataTest, emptyFileMetaDataIsSizeofOnly) {
  thrift::FileMetaData metadata;
  EXPECT_EQ(estimateFileSize(metadata), sizeof(thrift::FileMetaData));
}

// Schema is a heap vector of SchemaElement; each element's name string
// must be counted on top of the inline element bytes.
TEST(MetadataTest, fileMetaDataAccountsSchema) {
  thrift::FileMetaData metadata;
  thrift::SchemaElement element;
  element.name() = kLongString;
  metadata.schema()->push_back(element);
  metadata.schema()->push_back(element);
  size_t expected = sizeof(thrift::FileMetaData) +
      metadata.schema()->size() * sizeof(thrift::SchemaElement) +
      (*metadata.schema())[0].name()->capacity() +
      (*metadata.schema())[1].name()->capacity();
  EXPECT_EQ(estimateFileSize(metadata), expected);
}

// Each RowGroup's columns vector and its element heap payloads must
// flow into the file-level estimate.
TEST(MetadataTest, fileMetaDataAccountsRowGroupColumns) {
  thrift::FileMetaData metadata;
  thrift::RowGroup rowGroup;
  thrift::ColumnChunk column;
  column.file_path() = kLongString;
  rowGroup.columns()->push_back(column);
  rowGroup.columns()->push_back(column);
  metadata.row_groups()->push_back(rowGroup);
  size_t expected = sizeof(thrift::FileMetaData) +
      metadata.row_groups()->size() * sizeof(thrift::RowGroup);
  for (const auto& group : *metadata.row_groups()) {
    for (const auto& col : *group.columns()) {
      expected += estimateColumnSize(col);
    }
  }
  EXPECT_EQ(estimateFileSize(metadata), expected);
}

// created_by is a heap string on FileMetaData.
TEST(MetadataTest, fileMetaDataAccountsCreatedBy) {
  thrift::FileMetaData metadata;
  metadata.created_by() = kLongString;
  EXPECT_EQ(
      estimateFileSize(metadata),
      sizeof(thrift::FileMetaData) + metadata.created_by()->capacity());
}

// key_value_metadata uses the same per-element accounting as on
// ColumnChunk.
TEST(MetadataTest, fileMetaDataAccountsKeyValueMetadata) {
  thrift::FileMetaData metadata;
  thrift::KeyValue kv;
  kv.key() = kLongString;
  kv.value() = kLongString;
  metadata.key_value_metadata().ensure().push_back(kv);
  const auto& keyValueMetadata = *metadata.key_value_metadata();
  size_t expected = sizeof(thrift::FileMetaData) +
      keyValueMetadata.size() * sizeof(thrift::KeyValue) +
      keyValueMetadata[0].key()->capacity() +
      keyValueMetadata[0].value()->capacity();
  EXPECT_EQ(estimateFileSize(metadata), expected);
}

// column_orders is a fixed-size element vector; no string payloads.
TEST(MetadataTest, fileMetaDataAccountsColumnOrders) {
  thrift::FileMetaData metadata;
  metadata.column_orders().ensure().emplace_back();
  metadata.column_orders()->emplace_back();
  EXPECT_EQ(
      estimateFileSize(metadata),
      sizeof(thrift::FileMetaData) +
          metadata.column_orders()->size() * sizeof(thrift::ColumnOrder));
}

// footer_signing_key_metadata is a heap string on FileMetaData.
TEST(MetadataTest, fileMetaDataAccountsFooterSigningKey) {
  thrift::FileMetaData metadata;
  metadata.footer_signing_key_metadata() = kLongString;
  EXPECT_EQ(
      estimateFileSize(metadata),
      sizeof(thrift::FileMetaData) +
          metadata.footer_signing_key_metadata()->capacity());
}

} // namespace facebook::velox::parquet
