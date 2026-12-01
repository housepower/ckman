package common

import "strings"

var (
	sqlStringEscaper     = strings.NewReplacer(`\`, `\\`, `'`, `\'`)
	sqlIdentifierEscaper = strings.NewReplacer(`\`, `\\`, "`", "\\`")
)

func EscapeSQLString(value string) string {
	return sqlStringEscaper.Replace(value)
}

func EscapeSQLIdentifier(value string) string {
	return sqlIdentifierEscaper.Replace(value)
}
