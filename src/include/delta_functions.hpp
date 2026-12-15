//===----------------------------------------------------------------------===//
//                         DuckDB
//
// delta_functions.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/parser/parsed_data/create_table_function_info.hpp"

namespace duckdb {
class ExtensionLoader;

class DeltaBaseMetadataFunction : public TableFunction {
public:
	DeltaBaseMetadataFunction(Identifier name, table_function_bind_t bind);
};

class DeltaFileListFunction : public DeltaBaseMetadataFunction {
public:
	DeltaFileListFunction();
};

class DeltaDomainMetadataFunction : public DeltaBaseMetadataFunction {
public:
	DeltaDomainMetadataFunction();
};

class DeltaSnapshotInfoFunction : public DeltaBaseMetadataFunction {
public:
	DeltaSnapshotInfoFunction();
};

struct MetadataBindData : public TableFunctionData {
	MetadataBindData() {
	}

	//! The rows are read from the table's log at bind; a cached plan would keep returning them after new commits
	bool SupportStatementCache() const override {
		return false;
	}

	vector<vector<Value>> rows;
};

class TableFunction;

class DeltaFunctions {
public:
	static vector<TableFunctionSet> GetTableFunctions(ExtensionLoader &loader);
	static vector<ScalarFunctionSet> GetScalarFunctions(ExtensionLoader &loader);

private:
	//! Table Functions
	static TableFunctionSet GetDeltaScanFunction(ExtensionLoader &loader);
	static TableFunctionSet GetDeltaFileListFunction(ExtensionLoader &loader);
	static TableFunctionSet GetDeltaDomainMetadataFunction(ExtensionLoader &loader);
	static TableFunctionSet GetDeltaSnapshotInfoFunction(ExtensionLoader &loader);

	//! Scalar Functions
	static ScalarFunctionSet GetExpressionFunction(ExtensionLoader &loader);

	static ScalarFunctionSet GetWriteFileFunction(ExtensionLoader &loader);

	static vector<TableFunction> GetTransactionIdempotencyHelpers(DatabaseInstance &instance);
};
} // namespace duckdb
