package controller

import "testing"

func TestRenderMetricReplacesOnlyHostsPlaceholder(t *testing.T) {
	metric := `rate(http_requests{instance=~"{{.hosts}}"}) + rate(other{instance=~"{{ .hosts }}"})`
	want := `rate(http_requests{instance=~"(node1|node2):.*"}) + rate(other{instance=~"(node1|node2):.*"})`
	if got := renderMetric(metric, "(node1|node2):.*"); got != want {
		t.Fatalf("renderMetric() = %q, want %q", got, want)
	}

	untrusted := `{{printf "not evaluated"}}`
	if got := renderMetric(untrusted, "node1"); got != untrusted {
		t.Fatalf("non-hosts template was evaluated or changed: %q", got)
	}
}
