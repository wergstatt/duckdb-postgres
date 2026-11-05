//===----------------------------------------------------------------------===//
//                         DuckDB
//
// postgres_binary_reader.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "postgres_binary_parser.hpp"
#include "duckdb/main/client_context.hpp"
#include "postgres_result_reader.hpp"
#include "postgres_connection.hpp"

namespace duckdb {

enum class PostgresBinaryReaderMode { UNINITIALIZED, COPY, PLAIN_QUERY };

struct PostgresBinaryReader : public PostgresResultReader {
	explicit PostgresBinaryReader(PostgresConnection &con, const vector<column_t> &column_ids,
	                              const PostgresBindData &bind_data,
	                              optional_ptr<PostgresPreparedStatement> prepared_statement = nullptr);
	PostgresBinaryReader(unique_ptr<PostgresResult> bind_result, const vector<column_t> &column_ids,
	                     const PostgresBindData &bind_data);
	~PostgresBinaryReader() override;

public:
	void BeginCopy(ClientContext &context, const string &sql) override;
	PostgresReadResult Read(DataChunk &result) override;

private:
	bool FetchNextBuffer();
	void FreeBuffer();

	PostgresReadResult ReadCopy(DataChunk &result);
	PostgresReadResult ReadPlain(DataChunk &result);

private:
	PostgresBinaryReaderMode mode = PostgresBinaryReaderMode::UNINITIALIZED;
	PostgresBinaryParser parser;
	// copy mode
	data_ptr_t buffer = nullptr;
	// plain mode
	unique_ptr<PostgresResult> result;
	//! The result was run by bind instead of a scan query, so it holds all columns rather than only the projected ones
	bool result_of_bind = false;
	idx_t row_offset = 0;
};

} // namespace duckdb
