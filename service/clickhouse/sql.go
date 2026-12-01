package clickhouse

import "github.com/housepower/ckman/common"

func escapeSQLString(value string) string {
	return common.EscapeSQLString(value)
}

func escapeSQLIdentifier(value string) string {
	return common.EscapeSQLIdentifier(value)
}

func escapeSQLIdentifiers(values []string) []string {
	escaped := make([]string, len(values))
	for i, value := range values {
		escaped[i] = escapeSQLIdentifier(value)
	}
	return escaped
}

func escapeSQLStrings(values []string) []string {
	escaped := make([]string, len(values))
	for i, value := range values {
		escaped[i] = escapeSQLString(value)
	}
	return escaped
}
