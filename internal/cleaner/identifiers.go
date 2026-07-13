package cleaner

import "github.com/jackc/pgx/v5"

func quoteIdent(name string) string {
	return pgx.Identifier{name}.Sanitize()
}

func quoteQualified(schema, table string) string {
	return pgx.Identifier{schema, table}.Sanitize()
}
