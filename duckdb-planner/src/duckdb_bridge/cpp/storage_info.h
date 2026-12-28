#pragma once
#include "duckdb-planner/src/duckdb_bridge/cpp/catalog/table_entry.h"

#include "duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/table_function_catalog_entry.hpp"
#include "duckdb/storage/storage_extension.hpp"
#include "rust/cxx.h"

#include <string>
#include <unordered_map>
#include "duckdb-planner/src/duckdb_bridge/mod.rs.h"

struct PivotStorageInfo : public duckdb::StorageExtensionInfo {
	// The pivot transaction of the plan currently being extracted. Set by
	// `extract_plan` for the duration of one call (planning is single-threaded
	// per context) and stamped onto each `PivotTransaction` the transaction
	// manager starts, so table binding resolves against that plan's snapshot.
	const TransactionContext *current_transaction = nullptr;
	// Whether each schema asked about so far exists in `current_transaction`'s
	// snapshot, keyed by datastore and schema. Emptied with the transaction.
	std::unordered_map<std::string, bool> schema_existence;
	std::vector<duckdb::unique_ptr<PivotTableCatalogEntry>> table_entries;
	// The column list built for a table, kept between plans, next to the
	// columns Rust reported when it was built.
	struct TableColumns {
		rust::Vec<DuckDBColumn> reported;
		duckdb::shared_ptr<const duckdb::ColumnList> columns;
	};
	// Keyed by the table's catalog, schema and name.
	std::unordered_map<std::string, TableColumns> table_columns;
	// Function catalog entries synthesized on lookup; kept alive for the
	// duration of one plan alongside the table entries.
	std::vector<duckdb::unique_ptr<duckdb::ScalarFunctionCatalogEntry>> scalar_function_entries;
	std::vector<duckdb::unique_ptr<duckdb::TableFunctionCatalogEntry>> table_function_entries;

	PivotTableCatalogEntry *AddTableEntry(duckdb::unique_ptr<PivotTableCatalogEntry> entry);
	duckdb::ScalarFunctionCatalogEntry *AddScalarFunctionEntry(
	    duckdb::unique_ptr<duckdb::ScalarFunctionCatalogEntry> entry);
	duckdb::TableFunctionCatalogEntry *AddTableFunctionEntry(
	    duckdb::unique_ptr<duckdb::TableFunctionCatalogEntry> entry);
	void ClearTableEntries();
	// The column list kept for table `key`, if it was built from the columns
	// Rust reports now.
	duckdb::shared_ptr<const duckdb::ColumnList> FindColumns(const std::string &key,
	                                                        const rust::Vec<DuckDBColumn> &reported) const;
	// Keeps the column list built for table `key` from `reported`.
	void KeepColumns(const std::string &key, rust::Vec<DuckDBColumn> reported,
	                 duckdb::shared_ptr<const duckdb::ColumnList> columns);

	static PivotStorageInfo &Get(duckdb::DatabaseInstance &db);
};
