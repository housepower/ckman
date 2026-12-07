package ckconfig

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/housepower/ckman/model"
	"github.com/stretchr/testify/assert"
)

func TestGenerateKeeperXML(t *testing.T) {
	conf := model.CKManClickHouseConfig{
		NeedSudo: true,
		KeeperConf: &model.KeeperConf{
			KeeperNodes: []string{"192.168.101.102", "192.168.101.105", "192.168.101.107"},
			TcpPort:     9181,
			RaftPort:    9234,
			Path:        "/var/lib/",
			Expert: map[string]string{
				"four_letter_word_white_list": "ruok,srvr",
			},
			Coordination: model.Coordination{
				OperationTimeoutMs: 10000,
				SessionTimeoutMs:   30000,
				ForceSync:          true,
				Expert: map[string]string{
					"election_timeout_lower_bound_ms": "5000",
					"election_timeout_upper_bound_ms": "8000",
				},
			},
		},
	}
	filename := filepath.Join(t.TempDir(), "keeper_config.xml")
	_, err := GenerateKeeperXML(filename, &conf, true, 2)
	assert.NoError(t, err)

	data, err := os.ReadFile(filename)
	assert.NoError(t, err)
	content := string(data)
	assert.Contains(t, content, "<four_letter_word_white_list>ruok,srvr</four_letter_word_white_list>")
	assert.Contains(t, content, "<election_timeout_lower_bound_ms>5000</election_timeout_lower_bound_ms>")
	assert.Contains(t, content, "<election_timeout_upper_bound_ms>8000</election_timeout_upper_bound_ms>")
}
