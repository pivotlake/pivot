#include "duckdb-planner/src/duckdb_bridge/cpp/catalog/catalog.h"
#include "duckdb-planner/src/duckdb_bridge/cpp/common.h"
#include "duckdb-planner/src/duckdb_bridge/cpp/storage_info.h"

#include "duckdb/parser/parsed_data/create_schema_info.hpp"
#include "duckdb/parser/statement/create_statement.hpp"
#include "duckdb/planner/logical_operator.hpp"
#include "duckdb/storage/database_size.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/main/attached_database.hpp"

using namespace duckdb;

PivotCatalog::PivotCatalog(AttachedDatabase &db) : Catalog(db) {
}

void PivotCatalog::Initialize(bool load_builtin) {
}

string PivotCatalog::GetCatalogType() {
	return "pivot";
}

optional_ptr<CatalogEntry> PivotCatalog::CreateSchema(CatalogTransaction, CreateSchemaInfo &) { RUST_NOT_IMPLEMENTED; }

PivotSchemaCatalogEntry &PivotCatalog::FindOrCreateSchema(const std::string &name) {
	auto existing = schemas.find(name);
	if (existing != schemas.end()) {
		return *existing->second;
	}
	CreateSchemaInfo info;
	info.SetSchema(Identifier(name));
	auto entry = make_uniq<PivotSchemaCatalogEntry>(*this, info);
	auto &reference = *entry;
	schemas[name] = std::move(entry);
	return reference;
}

bool PivotCatalog::DoesSchemaExist(const std::string &name) {
	// Only a published transaction can answer: schema existence always comes
	// from the datastore's snapshot, never from this bridge. A lookup without
	// one is a bridge bug, so it fails rather than reporting the schema absent.
	auto &storage_info = PivotStorageInfo::Get(GetAttached().GetDatabase());
	if (!storage_info.current_transaction) {
		throw InternalException("pivot schema lookup with no pivot transaction published");
	}
	// One plan asks about the same schema for every table and function it
	// resolves, and the snapshot answers the same each time.
	auto &datastore = GetName().GetIdentifierName();
	auto key = datastore + '\0' + name;
	auto answered = storage_info.schema_existence.find(key);
	if (answered != storage_info.schema_existence.end()) {
		return answered->second;
	}
	auto exists = catalog_does_schema_exist(*storage_info.current_transaction, datastore, name);
	storage_info.schema_existence.emplace(std::move(key), exists);
	return exists;
}

optional_ptr<SchemaCatalogEntry> PivotCatalog::LookupSchema(CatalogTransaction transaction,
                                                            const EntryLookupInfo &schema_lookup,
                                                            OnEntryNotFound if_not_found) {
	// A lookup that names no schema is a reference to the default one.
	auto &requested = schema_lookup.GetEntryName();
	auto name = requested == INVALID_SCHEMA ? std::string(DEFAULT_SCHEMA) : requested;

	if (!DoesSchemaExist(name)) {
		if (if_not_found == OnEntryNotFound::THROW_EXCEPTION) {
			throw CatalogException("Schema \"%s\" not found", name);
		}
		return nullptr;
	}
	return &FindOrCreateSchema(name);
}

// Reports the schemas resolved so far rather than every schema the datastore
// holds: pivot answers schema existence by name through the transaction and
// never enumerates a datastore's schemas.
void PivotCatalog::ScanSchemas(ClientContext &context,
                               std::function<void(SchemaCatalogEntry &)> callback) {
	for (auto &entry : schemas) {
		callback(*entry.second);
	}
}

void PivotCatalog::DropSchema(ClientContext &, DropInfo &) { RUST_NOT_IMPLEMENTED; }
PhysicalOperator &PivotCatalog::PlanCreateTableAs(ClientContext &, PhysicalPlanGenerator &, LogicalCreateTable &, PhysicalOperator &) { RUST_NOT_IMPLEMENTED; }
PhysicalOperator &PivotCatalog::PlanInsert(ClientContext &, PhysicalPlanGenerator &, LogicalInsert &, optional_ptr<PhysicalOperator>) { RUST_NOT_IMPLEMENTED; }
PhysicalOperator &PivotCatalog::PlanDelete(ClientContext &, PhysicalPlanGenerator &, LogicalDelete &, PhysicalOperator &) { RUST_NOT_IMPLEMENTED; }
PhysicalOperator &PivotCatalog::PlanUpdate(ClientContext &, PhysicalPlanGenerator &, LogicalUpdate &, PhysicalOperator &) { RUST_NOT_IMPLEMENTED; }

unique_ptr<LogicalOperator> PivotCatalog::BindCreateIndex(Binder &, CreateStatement &, TableCatalogEntry &,
                                                          unique_ptr<LogicalOperator>) {
	throw NotImplementedException("CREATE INDEX is not supported: Pivot tables have no indexes");
}

DatabaseSize PivotCatalog::GetDatabaseSize(ClientContext &context) { return DatabaseSize(); }
bool PivotCatalog::InMemory() { return true; }
string PivotCatalog::GetDBPath() { return ""; }
