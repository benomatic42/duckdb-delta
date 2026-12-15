#include "delta_table_properties.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"

namespace duckdb {

//! Kernel v0.31.0, kernel/src/table_properties/mod.rs (the keys deserialize.rs parses)
static const char *const KERNEL_TABLE_PROPERTIES[] = {
    "delta.appendOnly",
    "delta.autoOptimize.autoCompact",
    "delta.autoOptimize.optimizeWrite",
    "delta.checkpointInterval",
    "delta.checkpoint.writeStatsAsJson",
    "delta.checkpoint.writeStatsAsStruct",
    "delta.columnMapping.mode",
    "delta.columnMapping.maxColumnId",
    "delta.dataSkippingNumIndexedCols",
    "delta.dataSkippingStatsColumns",
    "delta.deletedFileRetentionDuration",
    "delta.enableChangeDataFeed",
    "delta.enableDeletionVectors",
    "delta.enableTypeWidening",
    "delta.enableIcebergCompatV1",
    "delta.enableIcebergCompatV2",
    "delta.enableIcebergCompatV3",
    "delta.enableIcebergNativeV4",
    "delta.isolationLevel",
    "delta.logRetentionDuration",
    "delta.enableExpiredLogCleanup",
    "delta.randomizeFilePrefixes",
    "delta.randomPrefixLength",
    "delta.setTransactionRetentionDuration",
    "delta.targetFileSize",
    "delta.tuneFileSizesForRewrites",
    "delta.checkpointPolicy",
    "delta.enableRowTracking",
    "delta.rowTracking.materializedRowIdColumnName",
    "delta.rowTracking.materializedRowCommitVersionColumnName",
    "delta.rowTrackingSuspended",
    "delta.parquet.format.version",
    "delta.parquet.compression.codec",
    "delta.enableInCommitTimestamps",
    "delta.inCommitTimestampEnablementVersion",
    "delta.inCommitTimestampEnablementTimestamp",
    "delta.fileType.writeLocation",
};

//! Not a kernel property, but duckdb-delta reads it (it allows shredded VARIANT files), so kernel is the one to
//! refuse it at create
static const char *const DUCKDB_DELTA_TABLE_PROPERTIES[] = {
    "delta.enableVariantShredding",
};

//! Kernel v0.31.0, kernel/src/table_features/mod.rs (TableFeature's names)
static const char *const KERNEL_TABLE_FEATURES[] = {
    "appendOnly",
    "invariants",
    "checkConstraints",
    "changeDataFeed",
    "checkpointProtection",
    "collations",
    "collations-preview",
    "generatedColumns",
    "identityColumns",
    "inCommitTimestamp",
    "rowTracking",
    "domainMetadata",
    "icebergCompatV1",
    "icebergCompatV2",
    "icebergCompatV3",
    "icebergNativeV4-preview",
    "clustering",
    "materializePartitionColumns",
    "catalogManaged",
    "catalogOwned-preview",
    "columnMapping",
    "deletionVectors",
    "fileType",
    "fileType-preview",
    "timestampNtz",
    "typeWidening",
    "typeWidening-preview",
    "v2Checkpoint",
    "vacuumProtocolCheck",
    "variantType",
    "variantType-preview",
    "variantShredding",
    "variantShredding-preview",
    "adaptiveMetadata-preview",
    "allowColumnDefaults",
    "geospatial",
};

//! Kernel (v0.31+) lets CREATE set these, but DuckDB's Parquet writer does not follow them yet, so a table would
//! record a setting its DuckDB-written files do not have. (delta.parquet.format.version is not followed either, but
//! is accepted: CREATE has taken it since kernel v0.30.1.)
static const char *const UNHONORED_TABLE_PROPERTIES[] = {
    "delta.parquet.compression.codec",
};

static const char *const PROTOCOL_PROPERTIES[] = {
    "delta.minReaderVersion",
    "delta.minWriterVersion",
};

const vector<string> &DeltaTableProperties::KnownKeys() {
	static const vector<string> keys = [] {
		vector<string> result;
		for (auto key : KERNEL_TABLE_PROPERTIES) {
			result.emplace_back(key);
		}
		for (auto key : DUCKDB_DELTA_TABLE_PROPERTIES) {
			result.emplace_back(key);
		}
		for (auto feature : KERNEL_TABLE_FEATURES) {
			result.emplace_back(string("delta.feature.") + feature);
		}
		for (auto key : PROTOCOL_PROPERTIES) {
			result.emplace_back(key);
		}
		return result;
	}();
	return keys;
}

bool DeltaTableProperties::IsDeltaKey(const string &key) {
	return StringUtil::StartsWith(StringUtil::Lower(key), "delta.");
}

optional<string> DeltaTableProperties::FindKnownKey(const string &key) {
	for (auto &known : KnownKeys()) {
		if (StringUtil::CIEquals(known, key)) {
			return known;
		}
	}
	return optional<string>();
}

void DeltaTableProperties::ThrowIfUnknownDeltaKey(const string &key, const string &statement) {
	if (!IsDeltaKey(key)) {
		return;
	}
	auto known = FindKnownKey(key);
	if (known && *known == key) {
		return;
	}
	if (known) {
		throw InvalidInputException("%s: '%s' must be spelled '%s': DuckDB matches Delta table property keys exactly",
		                            statement, key, *known);
	}
	auto candidates = StringUtil::CandidatesMessage(StringUtil::TopNJaroWinkler(KnownKeys(), key, 3), "Did you mean");
	throw InvalidInputException("%s: unknown Delta table property '%s'\n%s", statement, key, candidates);
}

void DeltaTableProperties::ThrowIfUnhonoredKey(const string &key, const string &statement) {
	for (auto unhonored : UNHONORED_TABLE_PROPERTIES) {
		if (StringUtil::CIEquals(key, unhonored)) {
			throw NotImplementedException("%s: Delta table property '%s' is not supported: DuckDB does not apply it to "
			                              "the data files it writes",
			                              statement, unhonored);
		}
	}
}

} // namespace duckdb
