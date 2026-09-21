package neoparse

import pg_query "z.gfire.dev/supersql/internal/zpgparse/internal/pgproto"

func ParseToPgQuery(sql string) (*pg_query.ParseResult, error) {
	return ParseMode(sql, 0)
}
