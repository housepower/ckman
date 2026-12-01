package clickhouse

import (
	"strings"
	"testing"

	"github.com/housepower/ckman/model"
)

func TestBuildDropUserSQLEscapesClusterIdentifier(t *testing.T) {
	cluster := "ck` ON CLUSTER `injected"
	query, err := BuildDropUserSQL(cluster, "alice")
	if err != nil {
		t.Fatalf("BuildDropUserSQL returned error: %v", err)
	}
	if !strings.Contains(query, "ON CLUSTER `ck\\` ON CLUSTER \\`injected`") {
		t.Fatalf("cluster identifier was not escaped: %s", query)
	}
}

func TestBuildCreateUserSQLEscapesClusterIdentifier(t *testing.T) {
	req := model.RbacUserCreateReq{Name: "alice", Password: "secret", Access: model.RbacAccessReadOnly}
	stmts, err := BuildCreateUserSQL("ck`", req)
	if err != nil {
		t.Fatalf("BuildCreateUserSQL returned error: %v", err)
	}
	if len(stmts.Cluster) == 0 || !strings.Contains(stmts.Cluster[0], "ON CLUSTER `ck\\``") {
		t.Fatalf("cluster identifier was not escaped: %#v", stmts.Cluster)
	}
}
