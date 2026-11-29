#include "duckdb-planner/src/duckdb_bridge/cpp/storage_info.h"

#include "duckdb/main/config.hpp"

#include <cstring>

using namespace duckdb;

PivotStorageInfo &PivotStorageInfo::Get(DatabaseInstance &db) {
	auto ext = StorageExtension::Find(DBConfig::GetConfig(db), "pivotdb");
	return dynamic_cast<PivotStorageInfo &>(*ext->storage_info);
}

PivotTableCatalogEntry *PivotStorageInfo::AddTableEntry(unique_ptr<PivotTableCatalogEntry> entry) {
	auto *ptr = entry.get();
	table_entries.push_back(std::move(entry));
	return ptr;
}

ScalarFunctionCatalogEntry *PivotStorageInfo::AddScalarFunctionEntry(
    unique_ptr<ScalarFunctionCatalogEntry> entry) {
	auto *ptr = entry.get();
	scalar_function_entries.push_back(std::move(entry));
	return ptr;
}

shared_ptr<const ColumnList> PivotStorageInfo::FindColumns(const std::string &key,
                                                           const rust::Vec<DuckDBColumn> &reported) const {
	auto kept = table_columns.find(key);
	if (kept == table_columns.end() || kept->second.reported.size() != reported.size()) {
		return nullptr;
	}
	for (size_t i = 0; i < reported.size(); i++) {
		auto &was = kept->second.reported[i];
		auto &is = reported[i];
		// The names are compared in place: comparing two Rust strings is a call into Rust.
		bool same_name = was.name.size() == is.name.size() &&
		                 std::memcmp(was.name.data(), is.name.data(), is.name.size()) == 0;
		if (!same_name || was.duckdb_logical_type_id != is.duckdb_logical_type_id ||
		    was.decimal_width != is.decimal_width || was.decimal_scale != is.decimal_scale) {
			return nullptr;
		}
	}
	return kept->second.columns;
}

void PivotStorageInfo::KeepColumns(const std::string &key, rust::Vec<DuckDBColumn> reported,
                                   shared_ptr<const ColumnList> columns) {
	table_columns[key] = TableColumns {std::move(reported), std::move(columns)};
}

void PivotStorageInfo::ClearTableEntries() {
	table_entries.clear();
	scalar_function_entries.clear();
}
