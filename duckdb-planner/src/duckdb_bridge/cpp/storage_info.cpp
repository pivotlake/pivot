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

TableFunctionCatalogEntry *PivotStorageInfo::AddTableFunctionEntry(
    unique_ptr<TableFunctionCatalogEntry> entry) {
	auto *ptr = entry.get();
	table_function_entries.push_back(std::move(entry));
	return ptr;
}

// The names are compared in place: comparing two Rust strings is a call into Rust.
static bool same_type_nodes(const rust::Vec<DuckDBTypeNode> &was, const rust::Vec<DuckDBTypeNode> &is) {
	if (was.size() != is.size()) {
		return false;
	}
	for (size_t i = 0; i < is.size(); i++) {
		bool same_field_name =
		    was[i].field_name.size() == is[i].field_name.size() &&
		    std::memcmp(was[i].field_name.data(), is[i].field_name.data(), is[i].field_name.size()) == 0;
		if (!same_field_name || was[i].duckdb_logical_type_id != is[i].duckdb_logical_type_id ||
		    was[i].decimal_width != is[i].decimal_width || was[i].decimal_scale != is[i].decimal_scale ||
		    was[i].child_count != is[i].child_count) {
			return false;
		}
	}
	return true;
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
		bool same_nested_type = same_type_nodes(was.nested_type, is.nested_type);
		if (!same_name || !same_nested_type || was.duckdb_logical_type_id != is.duckdb_logical_type_id ||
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
	table_function_entries.clear();
}
