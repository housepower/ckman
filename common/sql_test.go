package common

import "testing"

func TestEscapeSQLString(t *testing.T) {
	tests := []struct {
		name  string
		input string
		want  string
	}{
		{name: "plain", input: "clickhouse", want: "clickhouse"},
		{name: "quote", input: "x' OR 1=1 --", want: `x\' OR 1=1 --`},
		{name: "backslash before quote", input: `x\' OR 1=1 --`, want: `x\\\' OR 1=1 --`},
		{name: "backslash", input: `a\b`, want: `a\\b`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := EscapeSQLString(tt.input); got != tt.want {
				t.Fatalf("EscapeSQLString(%q) = %q, want %q", tt.input, got, tt.want)
			}
		})
	}
}

func TestEscapeSQLIdentifier(t *testing.T) {
	tests := []struct {
		name  string
		input string
		want  string
	}{
		{name: "plain", input: "table_1", want: "table_1"},
		{name: "backtick", input: "table` ON CLUSTER `other", want: "table\\` ON CLUSTER \\`other"},
		{name: "backslash before backtick", input: `table\` + "`", want: "table\\\\\\`"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := EscapeSQLIdentifier(tt.input); got != tt.want {
				t.Fatalf("EscapeSQLIdentifier(%q) = %q, want %q", tt.input, got, tt.want)
			}
		})
	}
}
