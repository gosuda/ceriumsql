package neoparse

import pg_query "gosuda.org/ceriumsql/internal/zpgparse/internal/pgproto"

func ParseToPgQuery(sql string) (*pg_query.ParseResult, error) {
	return ParseMode(sql, 0)
}
