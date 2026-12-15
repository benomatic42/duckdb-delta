#include "delta_functions.hpp"
#include "delta_time_travel.hpp"
#include "delta_utils.hpp"
#include "functions/delta_scan/delta_multi_file_list.hpp"

#include "duckdb/common/operator/multiply.hpp"
#include "duckdb/common/types/timestamp.hpp"

namespace duckdb {

namespace {

//! The protocol and metadata of one snapshot, copied out of the kernel's borrowed view of them
struct DeltaSnapshotInfo {
	idx_t version = 0;

	int32_t min_reader_version = 0;
	int32_t min_writer_version = 0;
	optional<vector<string>> reader_features;
	optional<vector<string>> writer_features;

	string id;
	optional<string> name;
	optional<string> description;
	string format_provider;
	vector<pair<string, string>> format_options;
	string schema_string;
	vector<string> partition_columns;
	vector<pair<string, string>> configuration;
	optional<int64_t> created_time_ms;
};

optional<string> FromOptionalString(const ffi::OptionalValue<ffi::KernelStringSlice> &value) {
	if (value.tag == ffi::OptionalValue<ffi::KernelStringSlice>::Tag::None) {
		return std::nullopt;
	}
	return KernelUtils::FromDeltaString(value.some._0);
}

vector<string> FromStringArray(const ffi::FfiStringArray &array) {
	vector<string> result;
	for (uintptr_t i = 0; i < array.len; i++) {
		result.push_back(KernelUtils::FromDeltaString(array.ptr[i]));
	}
	return result;
}

optional<vector<string>> FromOptionalStringArray(const ffi::OptionalValue<ffi::FfiStringArray> &value) {
	if (value.tag == ffi::OptionalValue<ffi::FfiStringArray>::Tag::None) {
		return std::nullopt;
	}
	return FromStringArray(value.some._0);
}

vector<pair<string, string>> FromStringMap(const ffi::FfiStringMap &map) {
	vector<pair<string, string>> result;
	for (uintptr_t i = 0; i < map.len; i++) {
		result.emplace_back(KernelUtils::FromDeltaString(map.ptr[i].key),
		                    KernelUtils::FromDeltaString(map.ptr[i].value));
	}
	return result;
}

void CopySnapshotHint(ffi::NullableCvoid context, const ffi::FfiSnapshotHint *hint) {
	auto &info = *static_cast<DeltaSnapshotInfo *>(context);
	info.version = hint->version;

	auto &protocol = hint->protocol;
	info.min_reader_version = protocol.min_reader_version;
	info.min_writer_version = protocol.min_writer_version;
	info.reader_features = FromOptionalStringArray(protocol.reader_features);
	info.writer_features = FromOptionalStringArray(protocol.writer_features);

	auto &metadata = hint->metadata;
	info.id = KernelUtils::FromDeltaString(metadata.id);
	info.name = FromOptionalString(metadata.name);
	info.description = FromOptionalString(metadata.description);
	info.format_provider = KernelUtils::FromDeltaString(metadata.format_provider);
	info.format_options = FromStringMap(metadata.format_options);
	info.schema_string = KernelUtils::FromDeltaString(metadata.schema_string);
	info.partition_columns = FromStringArray(metadata.partition_columns);
	info.configuration = FromStringMap(metadata.configuration);
	if (metadata.created_time.tag == ffi::OptionalValue<int64_t>::Tag::Some) {
		info.created_time_ms = metadata.created_time.some._0;
	}
}

//! The snapshot hint export is the one kernel call that hands out the protocol and metadata actions whole, as the
//! log has them: the schema string as written, and an absent feature list told apart from an empty one. It reads
//! nothing from storage.
DeltaSnapshotInfo ReadSnapshotInfo(ffi::SharedSnapshot *snapshot, ffi::SharedExternEngine *engine) {
	DeltaSnapshotInfo info;
	bool visited;
	auto error = KernelUtils::TryUnpackResult(ffi::snapshot_to_snapshot_hint(snapshot, engine, &info, CopySnapshotHint),
	                                          visited);
	if (error.HasError()) {
		error.Throw();
	}
	return info;
}

LogicalType StringMapType() {
	return LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR);
}

LogicalType ProtocolType() {
	child_list_t<LogicalType> children;
	children.emplace_back("min_reader_version", LogicalType::INTEGER);
	children.emplace_back("min_writer_version", LogicalType::INTEGER);
	children.emplace_back("reader_features", LogicalType::LIST(LogicalType::VARCHAR));
	children.emplace_back("writer_features", LogicalType::LIST(LogicalType::VARCHAR));
	return LogicalType::STRUCT(std::move(children));
}

LogicalType MetadataType() {
	child_list_t<LogicalType> children;
	children.emplace_back("id", LogicalType::VARCHAR);
	children.emplace_back("name", LogicalType::VARCHAR);
	children.emplace_back("description", LogicalType::VARCHAR);
	children.emplace_back("format_provider", LogicalType::VARCHAR);
	children.emplace_back("format_options", StringMapType());
	children.emplace_back("schema_string", LogicalType::VARCHAR);
	children.emplace_back("partition_columns", LogicalType::LIST(LogicalType::VARCHAR));
	children.emplace_back("configuration", StringMapType());
	children.emplace_back("created_time", LogicalType::TIMESTAMP_TZ);
	return LogicalType::STRUCT(std::move(children));
}

Value OptionalVarchar(const optional<string> &value) {
	return value ? Value(*value) : Value(LogicalType::VARCHAR);
}

Value VarcharList(const vector<string> &values) {
	vector<Value> items;
	for (auto &value : values) {
		items.emplace_back(value);
	}
	return Value::LIST(LogicalType::VARCHAR, std::move(items));
}

Value OptionalVarcharList(const optional<vector<string>> &values) {
	return values ? VarcharList(*values) : Value(LogicalType::LIST(LogicalType::VARCHAR));
}

//! The kernel hands these maps out in hash order; sorted by key, a result does not change from run to run
Value StringMap(vector<pair<string, string>> entries) {
	std::sort(entries.begin(), entries.end());
	vector<Value> keys;
	vector<Value> values;
	for (auto &entry : entries) {
		keys.emplace_back(entry.first);
		values.emplace_back(entry.second);
	}
	return Value::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR, std::move(keys), std::move(values));
}

//! NULL for a time a TIMESTAMPTZ cannot hold, so that one out-of-range field does not hide the rest of the row
Value CreatedTime(const optional<int64_t> &created_time_ms) {
	int64_t micros;
	if (!created_time_ms || !TryMultiplyOperator::Operation(*created_time_ms, Interval::MICROS_PER_MSEC, micros)) {
		return Value(LogicalType::TIMESTAMP_TZ);
	}
	return Value::TIMESTAMPTZ(timestamp_tz_t(micros));
}

vector<Value> ToRow(const DeltaSnapshotInfo &info) {
	child_list_t<Value> protocol;
	protocol.emplace_back("min_reader_version", Value::INTEGER(info.min_reader_version));
	protocol.emplace_back("min_writer_version", Value::INTEGER(info.min_writer_version));
	protocol.emplace_back("reader_features", OptionalVarcharList(info.reader_features));
	protocol.emplace_back("writer_features", OptionalVarcharList(info.writer_features));

	child_list_t<Value> metadata;
	metadata.emplace_back("id", Value(info.id));
	metadata.emplace_back("name", OptionalVarchar(info.name));
	metadata.emplace_back("description", OptionalVarchar(info.description));
	metadata.emplace_back("format_provider", Value(info.format_provider));
	metadata.emplace_back("format_options", StringMap(info.format_options));
	metadata.emplace_back("schema_string", Value(info.schema_string));
	metadata.emplace_back("partition_columns", VarcharList(info.partition_columns));
	metadata.emplace_back("configuration", StringMap(info.configuration));
	metadata.emplace_back("created_time", CreatedTime(info.created_time_ms));

	vector<Value> row;
	row.push_back(Value::UBIGINT(info.version));
	row.push_back(Value::STRUCT(std::move(protocol)));
	row.push_back(Value::STRUCT(std::move(metadata)));
	return row;
}

DeltaTimeTravelSpec ParseTimeTravel(ClientContext &context, const TableFunctionBindInput &input) {
	DeltaTimeTravelSpec spec;
	for (auto &kv : input.named_parameters) {
		auto option = StringUtil::Lower(kv.first.GetIdentifierName());
		auto &value = kv.second;
		if (!spec.IsLatest()) {
			throw InvalidInputException("delta_snapshot_info: 'version' and 'timestamp' are mutually exclusive");
		}
		if (value.IsNull()) {
			throw InvalidInputException("delta_snapshot_info: '%s' cannot be NULL", option);
		}
		if (option == "version") {
			spec = DeltaTimeTravelSpec::FromVersion(value.DefaultCastAs(LogicalType::UBIGINT).GetValue<idx_t>());
		} else if (option == "timestamp") {
			spec = DeltaTimeTravelSpec::FromTimestamp(
			    value.CastAs(context, LogicalType::TIMESTAMP_TZ).GetValue<timestamp_tz_t>());
		}
	}
	return spec;
}

unique_ptr<FunctionData> DeltaSnapshotInfoBind(ClientContext &context, TableFunctionBindInput &input,
                                               vector<LogicalType> &return_types, vector<Identifier> &names) {
	if (input.inputs[0].IsNull()) {
		throw InvalidInputException("delta_snapshot_info: the path cannot be NULL");
	}
	auto spec = ParseTimeTravel(context, input);

	// Loaded as delta_scan loads it, so secrets and time travel resolve the same way
	DeltaMultiFileList file_list(context, input.inputs[0].ToString(), DConstants::INVALID_INDEX);
	file_list.Pin(spec);
	file_list.GetVersion();

	names.emplace_back("version");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("protocol");
	return_types.emplace_back(ProtocolType());
	names.emplace_back("metadata");
	return_types.emplace_back(MetadataType());

	auto result = make_uniq<MetadataBindData>();
	{
		auto snapshot_ref = file_list.snapshot->GetLockingRef();
		result->rows.push_back(ToRow(ReadSnapshotInfo(snapshot_ref.GetPtr(), file_list.extern_engine.get())));
	}
	return std::move(result);
}

} // namespace

DeltaSnapshotInfoFunction::DeltaSnapshotInfoFunction()
    : DeltaBaseMetadataFunction("delta_snapshot_info", DeltaSnapshotInfoBind) {
	GetSignature().WithTypedKwargs("options", [&](TypedKwargs &options) {
		options.Add("version", LogicalType::UBIGINT).Add("timestamp", LogicalType::TIMESTAMP_TZ);
	});
}

TableFunctionSet DeltaFunctions::GetDeltaSnapshotInfoFunction(ExtensionLoader &loader) {
	TableFunctionSet function_set("delta_snapshot_info");
	DeltaSnapshotInfoFunction fun;
	function_set.AddFunction(fun);
	return function_set;
}

} // namespace duckdb
