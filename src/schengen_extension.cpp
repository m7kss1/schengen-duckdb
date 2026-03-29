#define DUCKDB_EXTENSION_MAIN

#include "schengen_extension.hpp"

#include "Common/partition.h"
#include "Common/rands.h"
#include "Common/registry.h"
#include "Tables/register_tables.h"
#include "arrow/c/bridge.h"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/common/arrow/arrow_wrapper.hpp"
#include "duckdb/common/exception_format_value.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/function/table/arrow.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/parser/parsed_data/create_view_info.hpp"
#include "duckdb/storage/statistics/node_statistics.hpp"

#include <array>
#include <memory>
#include <mutex>
#include <string>
#include <utility>
#include <vector>

namespace duckdb {
namespace {

constexpr idx_t SCHENGEN_SETUP_CARDINALITY = 8;

const std::array<const char *, SCHENGEN_SETUP_CARDINALITY> &DefaultTableNames() {
	static const std::array<const char *, SCHENGEN_SETUP_CARDINALITY> table_names = {
	    "region", "nation", "supplier", "part", "partsupp", "customer", "orders", "lineitem"};
	return table_names;
}

void EnsureRegistryInitialized() {
	static std::once_flag once;
	std::call_once(once, []() { RegisterTables(); });
}

string BuildViewSQL(const string &table_name, double scale_factor) {
	return StringUtil::Format("SELECT * FROM schengen_scan(%s, %s)", SQLString(table_name),
	                          Value(scale_factor).ToSQLString());
}

void CreateOrReplaceTempView(ClientContext &context, const string &view_name, double scale_factor) {
	auto info = make_uniq<CreateViewInfo>();
	info->catalog = TEMP_CATALOG;
	info->schema = DEFAULT_SCHEMA;
	info->temporary = true;
	info->view_name = view_name;
	info->on_conflict = OnCreateConflict::REPLACE_ON_CONFLICT;
	info->sql = BuildViewSQL(view_name, scale_factor);

	auto view_info = CreateViewInfo::FromSelect(context, std::move(info));
	auto &catalog = Catalog::GetCatalog(context, TEMP_CATALOG);
	catalog.CreateView(context, *view_info);
}

void CreateOrReplaceTempViews(ClientContext &context, double scale_factor) {
	for (const auto *table_name : DefaultTableNames()) {
		CreateOrReplaceTempView(context, table_name, scale_factor);
	}
}

struct SchengenStreamFactory {
	SchengenStreamFactory(string table_name_p, const TableMetadata &metadata_p, double scale_factor_p)
	    : table_name(std::move(table_name_p)), metadata(&metadata_p), scale_factor(scale_factor_p) {
	}

	string table_name;
	const TableMetadata *metadata;
	double scale_factor;
};

class SchengenArrowStreamWrapper final : public ArrowArrayStreamWrapper {
public:
	explicit SchengenArrowStreamWrapper(const SchengenStreamFactory &factory)
	    : table_name(factory.table_name), metadata(*factory.metadata), schema(factory.metadata->schema),
	      scale_factor(factory.scale_factor), pool(arrow::default_memory_pool()), text_pool(&TextPool::Default()) {
		auto &registry = TableRegistry::Instance();
		generator = registry.CreateGenerator(table_name, pool);
		if (!generator) {
			throw InvalidInputException("Unknown table: %s", table_name);
		}

		const ScaleConfig scale {.factor = scale_factor};
		const auto partition = MakePartitionPlan(metadata, scale, 1, 1);
		GeneratorContext ctx {
		    .scale = scale,
		    .partition = partition,
		    .text_pool = text_pool,
		    .pool = pool,
		};
		generator->Reset(ctx);

		number_of_rows = NumericCast<int64_t>(scale.RowCount(metadata));

		arrow_array_stream.private_data = this;
		arrow_array_stream.get_schema = MyStreamGetSchema;
		arrow_array_stream.get_next = MyStreamGetNext;
		arrow_array_stream.release = MyStreamRelease;
		arrow_array_stream.get_last_error = MyStreamGetLastError;
	}

private:
	static SchengenArrowStreamWrapper &Get(ArrowArrayStream *stream) {
		D_ASSERT(stream);
		D_ASSERT(stream->private_data);
		return *reinterpret_cast<SchengenArrowStreamWrapper *>(stream->private_data);
	}

	static int MyStreamGetSchema(ArrowArrayStream *stream, ArrowSchema *out) {
		auto &self = Get(stream);
		if (!stream->release) {
			self.last_error = "stream was released";
			return -1;
		}
		out->release = nullptr;
		const auto status = arrow::ExportSchema(*self.schema, out);
		if (!status.ok()) {
			self.last_error = status.ToString();
			return -1;
		}
		return 0;
	}

	static int MyStreamGetNext(ArrowArrayStream *stream, ArrowArray *out) {
		auto &self = Get(stream);
		if (!stream->release) {
			self.last_error = "stream was released";
			return -1;
		}
		out->release = nullptr;
		if (self.finished) {
			return 0;
		}

		TableBatch batch;
		bool has_batch = false;
		try {
			has_batch = self.generator->NextBatch(STANDARD_VECTOR_SIZE, &batch);
		} catch (const std::exception &ex) {
			self.last_error = ex.what();
			return -1;
		}

		if (!has_batch) {
			self.finished = true;
			return 0;
		}

		auto record_batch = arrow::RecordBatch::Make(self.schema, batch.row_count, batch.columns);
		const auto status = arrow::ExportRecordBatch(*record_batch, out);
		if (!status.ok()) {
			self.last_error = status.ToString();
			return -1;
		}
		return 0;
	}

	static void MyStreamRelease(ArrowArrayStream *stream) {
		if (!stream || !stream->release) {
			return;
		}
		stream->release = nullptr;
	}

	static const char *MyStreamGetLastError(ArrowArrayStream *stream) {
		if (!stream || !stream->release) {
			return "stream was released";
		}
		return Get(stream).last_error.c_str();
	}

	string table_name;
	const TableMetadata &metadata;
	std::shared_ptr<arrow::Schema> schema;
	double scale_factor;
	arrow::MemoryPool *pool;
	const TextPool *text_pool;
	std::unique_ptr<ITableGenerator> generator;
	string last_error;
	bool finished = false;
};

unique_ptr<ArrowArrayStreamWrapper> ProduceSchengenArrowStream(uintptr_t stream_factory_ptr,
                                                               ArrowStreamParameters &parameters) {
	(void)parameters;
	auto &factory = *reinterpret_cast<SchengenStreamFactory *>(stream_factory_ptr);
	return make_uniq<SchengenArrowStreamWrapper>(factory);
}

struct SchengenScanBindData final : public ArrowScanFunctionData {
	SchengenScanBindData(ClientContext &context, string table_name_p, const TableMetadata &metadata_p, double scale_factor_p,
	                     shared_ptr<SchengenStreamFactory> factory_p)
	    : ArrowScanFunctionData(ProduceSchengenArrowStream, reinterpret_cast<uintptr_t>(factory_p.get())),
	      table_name(std::move(table_name_p)), metadata(&metadata_p), scale_factor(scale_factor_p),
	      cardinality(NumericCast<idx_t>(ScaleConfig {.factor = scale_factor_p}.RowCount(metadata_p))),
	      factory(std::move(factory_p)) {
		const auto status = arrow::ExportSchema(*metadata->schema, &schema_root.arrow_schema);
		if (!status.ok()) {
			throw InvalidInputException(
			    StringUtil::Format("Failed to export schema for table \"%s\": %s", table_name, status.ToString()));
		}
		ArrowTableFunction::PopulateArrowTableSchema(context, arrow_table, schema_root.arrow_schema);
		all_types = arrow_table.GetTypes();
		projection_pushdown_enabled = false;
	}

	SchengenScanBindData(const SchengenScanBindData &other)
	    : ArrowScanFunctionData(ProduceSchengenArrowStream, reinterpret_cast<uintptr_t>(other.factory.get())),
	      table_name(other.table_name), metadata(other.metadata), scale_factor(other.scale_factor),
	      cardinality(other.cardinality), factory(other.factory) {
		const auto status = arrow::ExportSchema(*metadata->schema, &schema_root.arrow_schema);
		if (!status.ok()) {
			throw InvalidInputException(
			    StringUtil::Format("Failed to export schema for table \"%s\": %s", table_name, status.ToString()));
		}
		arrow_table = other.arrow_table;
		all_types = other.all_types;
		projection_pushdown_enabled = false;
		column_ids = other.column_ids;
	}

	unique_ptr<FunctionData> Copy() const override {
		return make_uniq<SchengenScanBindData>(*this);
	}

	bool Equals(const FunctionData &other_p) const override {
		auto other = dynamic_cast<const SchengenScanBindData *>(&other_p);
		if (!other) {
			return false;
		}
		return table_name == other->table_name && scale_factor == other->scale_factor;
	}

	string table_name;
	const TableMetadata *metadata;
	double scale_factor;
	idx_t cardinality;
	shared_ptr<SchengenStreamFactory> factory;
};

unique_ptr<FunctionData> SchengenScanBind(ClientContext &context, TableFunctionBindInput &input,
                                          vector<LogicalType> &return_types, vector<string> &names) {
	EnsureRegistryInitialized();

	const auto table_name = input.inputs[0].GetValue<string>();
	const auto scale_factor = input.inputs[1].GetValue<double>();
	if (scale_factor <= 0.0) {
		throw BinderException("schengen_scan scale_factor must be > 0");
	}

	auto &registry = TableRegistry::Instance();
	const auto *metadata = registry.FindMetadata(table_name);
	if (!metadata) {
		throw BinderException("Unknown table: %s", table_name);
	}

	auto factory = duckdb::make_shared_ptr<SchengenStreamFactory>(table_name, *metadata, scale_factor);
	auto bind_data = make_uniq<SchengenScanBindData>(context, table_name, *metadata, scale_factor, std::move(factory));
	names = bind_data->arrow_table.GetNames();
	return_types = bind_data->arrow_table.GetTypes();
	return std::move(bind_data);
}

unique_ptr<NodeStatistics> SchengenScanCardinality(ClientContext &context, const FunctionData *bind_data_p) {
	(void)context;
	auto &bind_data = bind_data_p->Cast<SchengenScanBindData>();
	return make_uniq<NodeStatistics>(bind_data.cardinality, bind_data.cardinality);
}

struct SchengenSetupBindData final : public TableFunctionData {
	explicit SchengenSetupBindData(double scale_factor_p) : scale_factor(scale_factor_p) {
	}

	unique_ptr<FunctionData> Copy() const override {
		return make_uniq<SchengenSetupBindData>(scale_factor);
	}

	bool Equals(const FunctionData &other_p) const override {
		auto other = dynamic_cast<const SchengenSetupBindData *>(&other_p);
		if (!other) {
			return false;
		}
		return scale_factor == other->scale_factor;
	}

	double scale_factor;
};

struct SchengenSetupGlobalState final : public GlobalTableFunctionState {
	SchengenSetupGlobalState() {
		for (const auto *table_name : DefaultTableNames()) {
			view_names.emplace_back(table_name);
		}
	}

	idx_t MaxThreads() const override {
		return 1;
	}

	vector<string> view_names;
};

struct SchengenSetupLocalState final : public LocalTableFunctionState {
	idx_t offset = 0;
};

unique_ptr<FunctionData> SchengenSetupBind(ClientContext &context, TableFunctionBindInput &input,
                                           vector<LogicalType> &return_types, vector<string> &names) {
	(void)context;
	const auto scale_factor = input.inputs[0].GetValue<double>();
	if (scale_factor <= 0.0) {
		throw BinderException("schengen scale_factor must be > 0");
	}

	names.emplace_back("table_name");
	return_types.emplace_back(LogicalType::VARCHAR);
	return make_uniq<SchengenSetupBindData>(scale_factor);
}

unique_ptr<GlobalTableFunctionState> SchengenSetupInitGlobal(ClientContext &context, TableFunctionInitInput &input) {
	EnsureRegistryInitialized();
	auto &bind_data = input.bind_data->Cast<SchengenSetupBindData>();
	CreateOrReplaceTempViews(context, bind_data.scale_factor);
	return make_uniq<SchengenSetupGlobalState>();
}

unique_ptr<LocalTableFunctionState> SchengenSetupInitLocal(ExecutionContext &context, TableFunctionInitInput &input,
                                                           GlobalTableFunctionState *global_state) {
	(void)context;
	(void)input;
	(void)global_state;
	return make_uniq<SchengenSetupLocalState>();
}

void SchengenSetupFunction(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	(void)context;
	auto &global_state = data_p.global_state->Cast<SchengenSetupGlobalState>();
	auto &local_state = data_p.local_state->Cast<SchengenSetupLocalState>();

	idx_t index = 0;
	while (index < STANDARD_VECTOR_SIZE && local_state.offset < global_state.view_names.size()) {
		output.SetValue(0, index, Value(global_state.view_names[local_state.offset]));
		++local_state.offset;
		++index;
	}
	output.SetCardinality(index);
}

unique_ptr<NodeStatistics> SchengenSetupCardinality(ClientContext &context, const FunctionData *bind_data) {
	(void)context;
	(void)bind_data;
	return make_uniq<NodeStatistics>(SCHENGEN_SETUP_CARDINALITY, SCHENGEN_SETUP_CARDINALITY);
}

void RegisterSchengenScan(ExtensionLoader &loader) {
	TableFunction scan_function("schengen_scan", {LogicalType::VARCHAR, LogicalType::DOUBLE},
	                            ArrowTableFunction::ArrowScanFunction, SchengenScanBind,
	                            ArrowTableFunction::ArrowScanInitGlobal, ArrowTableFunction::ArrowScanInitLocal);
	scan_function.cardinality = SchengenScanCardinality;
	scan_function.projection_pushdown = false;
	scan_function.filter_pushdown = false;
	scan_function.filter_prune = false;
	loader.RegisterFunction(scan_function);
}

void RegisterSchengenSetup(ExtensionLoader &loader) {
	TableFunction setup_function("schengen", {LogicalType::DOUBLE}, SchengenSetupFunction, SchengenSetupBind,
	                             SchengenSetupInitGlobal, SchengenSetupInitLocal);
	setup_function.cardinality = SchengenSetupCardinality;
	loader.RegisterFunction(setup_function);
}

static void LoadInternal(ExtensionLoader &loader) {
	EnsureRegistryInitialized();
	RegisterSchengenScan(loader);
	RegisterSchengenSetup(loader);
}

} // namespace

void SchengenExtension::Load(ExtensionLoader &loader) {
	LoadInternal(loader);
}

std::string SchengenExtension::Name() {
	return "schengen";
}

std::string SchengenExtension::Version() const {
#ifdef EXT_VERSION_SCHENGEN
	return EXT_VERSION_SCHENGEN;
#else
	return "";
#endif
}

} // namespace duckdb

extern "C" {

DUCKDB_CPP_EXTENSION_ENTRY(schengen, loader) {
	duckdb::SchengenExtension extension;
	extension.Load(loader);
}
}
