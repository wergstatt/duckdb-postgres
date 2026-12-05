#include "duckdb/common/vector/list_vector.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/common/vector/map_vector.hpp"
#include "duckdb/common/vector/string_vector.hpp"
#include "duckdb/common/vector/struct_vector.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "postgres_binary_reader.hpp"
#include "postgres_scanner.hpp"

namespace duckdb {

PostgresBinaryReader::PostgresBinaryReader(ClientContext &context, PostgresConnection &con_p,
                                           const vector<column_t> &column_ids, const PostgresBindData &bind_data,
                                           optional_ptr<PostgresPreparedStatement> prepared_statement)
    : PostgresResultReader(context, con_p, column_ids, bind_data, prepared_statement),
      parser(bind_data.types, bind_data.postgres_types, bind_data.type_config) {
	if (bind_data.query_mode == PostgresQueryMode::PLAIN_QUERY_BINARY) {
		this->mode = PostgresBinaryReaderMode::PLAIN_QUERY;
	} else {
		this->mode = PostgresBinaryReaderMode::COPY;
	}
}

PostgresBinaryReader::~PostgresBinaryReader() {
	FreeBuffer();
	if (copy_stream != 0) {
		// the scan was stopped before the end of the COPY data
		con.AbortStream(context, copy_stream);
	}
}

void PostgresBinaryReader::BeginCopy(ClientContext &context, const string &sql) {
	if (mode == PostgresBinaryReaderMode::PLAIN_QUERY) {
		BeginStream(context, sql, 1);
	} else {
		// COPY does not use the statement, it must be closed before the connection enters the COPY state
		DestroyPreparedStatement();
		copy_stream = con.BeginCopyFrom(context, sql);
		if (!FetchNextBuffer()) {
			throw IOException("Failed to fetch header for COPY");
		}
		parser.CheckHeader();
	}
}

PostgresReadResult PostgresBinaryReader::Read(DataChunk &result) {
	if (mode == PostgresBinaryReaderMode::PLAIN_QUERY) {
		return ReadPlain(result);
	} else {
		return ReadCopy(result);
	}
}

PostgresReadResult PostgresBinaryReader::ReadCopy(DataChunk &output) {
	auto result = PostgresReadResult::HAVE_MORE_TUPLES;
	while (output.size() < STANDARD_VECTOR_SIZE) {
		if (parser.ReadChunk(output, column_ids)) {
			break;
		}
		FreeBuffer();
		if (!FetchNextBuffer()) {
			result = PostgresReadResult::FINISHED;
			break;
		}
	}
	output.SetChildCardinality(output.size());
	return result;
}

bool PostgresBinaryReader::FetchNextBuffer() {
	data_ptr_t new_buffer = nullptr;
	idx_t len = 0;
	// the result of the COPY is checked at the end of the data
	if (!con.ReadCopyData(context, copy_stream, new_buffer, len)) {
		copy_stream = 0;
		return false;
	}

	// take ownership of the buffer before validating it, so that a short read
	// does not leak it - PQgetCopyData allocates even when it returns a length
	// we cannot use
	buffer = new_buffer;

	// we expect at least 2 bytes in each message for the tuple count
	if (!new_buffer || len < sizeof(int16_t)) {
		throw IOException("Unable to read binary COPY data from Postgres: %s", string(PQerrorMessage(con.GetConn())));
	}
	parser.SetBuffer(buffer, len);
	return true;
}

void PostgresBinaryReader::FreeBuffer() {
	if (mode == PostgresBinaryReaderMode::PLAIN_QUERY) {
		result.reset();
		row_offset = 0;
	} else {
		if (buffer) {
			PQfreemem(buffer);
		}
		buffer = nullptr;
	}
}

static void ReadResultChunk(PostgresResult &result, idx_t &row_offset, idx_t &output_offset,
                            const vector<column_t> &column_ids, const PostgresBindData &bind_data,
                            PostgresBinaryParser &parser, bool projected_result, DataChunk &output) {
	for (; output_offset < STANDARD_VECTOR_SIZE && row_offset < result.Count(); row_offset++, output_offset++) {
		for (idx_t output_idx = 0; output_idx < output.ColumnCount(); output_idx++) {
			auto col_idx = column_ids[output_idx];
			auto &out_vec = output.data[output_idx];

			if (!projected_result && IsVirtualColumn(col_idx)) {
				FlatVector::SetNull(out_vec, output_offset, true);
				continue;
			}
			// a bind result holds all columns of the query; a scan query holds only the projected ones
			auto result_idx = projected_result ? output_idx : col_idx;
			if (result.IsNull(row_offset, result_idx)) {
				FlatVector::SetNull(out_vec, output_offset, true);
				continue;
			}

			// Obtain the raw binary data from the result cell
			auto val = result.GetStringRef(row_offset, result_idx);
			parser.SetBuffer(data_ptr_cast(val.GetDataWriteable()), val.GetSize());

			if (col_idx == COLUMN_IDENTIFIER_ROW_ID) {
				PostgresType ctid_type;
				ctid_type.info = PostgresTypeAnnotation::CTID;
				parser.ParseValue(LogicalType::BIGINT, ctid_type, NumericCast<int32_t>(val.GetSize()), out_vec,
				                  output_offset);
			} else if (col_idx == POSTGRES_COLUMN_IDENTIFIER_TABLE_OID) {
				parser.ParseValue(LogicalType::BIGINT, PostgresType(), NumericCast<int32_t>(val.GetSize()), out_vec,
				                  output_offset);
			} else {
				parser.ParseValue(bind_data.types[col_idx], bind_data.postgres_types[col_idx],
				                  NumericCast<int32_t>(val.GetSize()), out_vec, output_offset);
			}
		}
	}
}

unique_ptr<ColumnDataCollection> PostgresBinaryReader::MaterializeResult(ClientContext &context, PostgresResult &result,
                                                                         const vector<column_t> &column_ids,
                                                                         const PostgresBindData &bind_data) {
	vector<LogicalType> types;
	types.reserve(column_ids.size());
	for (auto column_id : column_ids) {
		types.push_back(IsVirtualColumn(column_id) ? LogicalType::BIGINT : bind_data.types[column_id]);
	}
	// the collection is allocated by the buffer manager: it is subject to the memory limit and can be spilled to disk
	auto collection = make_uniq<ColumnDataCollection>(BufferManager::GetBufferManager(context), types);
	if (result.Count() == 0) {
		return collection;
	}
	PostgresBinaryParser parser(bind_data.types, bind_data.postgres_types, bind_data.type_config);
	DataChunk chunk;
	chunk.Initialize(Allocator::Get(context), types);
	ColumnDataAppendState append_state;
	collection->InitializeAppend(append_state);
	idx_t row_offset = 0;
	while (row_offset < result.Count()) {
		// the result is read in the initialization of the scan, the executor does not check for interrupts here
		context.InterruptCheck();
		chunk.Reset();
		idx_t output_offset = 0;
		ReadResultChunk(result, row_offset, output_offset, column_ids, bind_data, parser, false, chunk);
		chunk.SetChildCardinality(output_offset);
		collection->Append(append_state, chunk);
	}
	return collection;
}

PostgresReadResult PostgresBinaryReader::ReadPlain(DataChunk &output) {
	// the values are copied from the result, so the chunk can be filled with the rows of several result chunks
	idx_t output_offset = output.size();
	bool finished = false;
	while (output_offset < STANDARD_VECTOR_SIZE) {
		if (!result || row_offset >= result->Count()) {
			if (!NextResultChunk()) {
				finished = true;
				break;
			}
			continue;
		}
		ReadResultChunk(*result, row_offset, output_offset, column_ids, bind_data, parser, true, output);
	}
	output.SetChildCardinality(output_offset);
	return finished ? PostgresReadResult::FINISHED : PostgresReadResult::HAVE_MORE_TUPLES;
}

} // namespace duckdb
