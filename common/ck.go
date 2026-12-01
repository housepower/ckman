package common

import (
	"context"
	"crypto/sha1"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/housepower/ckman/config"
	"github.com/housepower/ckman/log"
	"github.com/housepower/ckman/model"
	"github.com/pkg/errors"
)

var ConnectPool sync.Map

const (
	ClickHouseLocalTablePrefix       string = "local_"
	ClickHouseDistributedTablePrefix string = "dist_"
	ClickHouseDistTableOnLogicPrefix string = "dist_logic_"
	ClickHouseLocalViewPrefix        string = "mv_"
	ClickHouseDistributedViewPrefix  string = "dist_mv_"
	ClickHouseLogicViewPrefix        string = "dist_logic_mv_"
	ClickHouseAggregateTablePrefix   string = "agg_"
	ClickHouseAggDistTablePrefix     string = "dist_agg_"
	ClickHouseAggLogicTablePrefix    string = "dist_logic_agg_"

	NetLoopBack string = "127.0.0.1"
)

type Connection struct {
	opts    clickhouse.Options
	orderId string
	conn    *Conn
}

type ConnBase struct {
	Addr []string
	Auth clickhouse.Auth
	// Protocol and TLS must be part of the pool key: Addr/Auth alone don't
	// change when a cluster flips Protocol=http from plaintext to TLS (same
	// host:HttpPort, same credentials), so without them a lookup would hit
	// the pre-switch connection whose connector has no TLS config at all.
	// TLS is deliberately a bool, not the *tls.Config itself - tls.Config
	// carries function fields (VerifyPeerCertificate, GetCertificate, ...)
	// that json.Marshal either errors on or serializes unstably, which would
	// make the hash non-deterministic across otherwise-identical calls.
	Protocol clickhouse.Protocol
	TLS      bool
}

// connOrderId derives the connection-pool cache key from a ConnBase. Pulled
// out of ConnectClickHouse as its own function so the hash inputs (in
// particular: does it actually vary with Protocol/TLS?) can be verified in a
// unit test without dialing a real ClickHouse server.
func connOrderId(base ConnBase) (string, error) {
	raw, err := json.Marshal(base)
	if err != nil {
		return "", err
	}
	hashInBytes := sha256.Sum256(raw)
	return hex.EncodeToString(hashInBytes[:]), nil
}

func ConnectClickHouse(host string, database string, opt model.ConnetOption) (*Conn, error) {
	return ConnectClickHouseWithCtx(context.Background(), host, database, opt)
}

// ConnectClickHouseWithCtx returns a pooled or newly opened ClickHouse
// connection while applying ctx to pool validation and the initial Ping.
// DialTimeout remains the driver's upper bound; an earlier ctx deadline wins.
func ConnectClickHouseWithCtx(ctx context.Context, host string, database string, opt model.ConnetOption) (*Conn, error) {
	opts := clickhouse.Options{
		Addr: []string{fmt.Sprintf("%s:%d", host, opt.Port)},
		Auth: clickhouse.Auth{
			Database: database,
			Username: opt.User,
			Password: opt.Password,
		},
		Protocol:         opt.Protocol,
		DialTimeout:      time.Duration(10) * time.Second,
		ConnOpenStrategy: clickhouse.ConnOpenInOrder,
		ReadTimeout:      time.Second * time.Duration(opt.MaxRead),
		Settings:         opt.Settings,
	}

	if opt.Secure {
		opts.TLS = &tls.Config{
			InsecureSkipVerify: opt.InsecureSkipVerify,
		}
	}

	if opt.Protocol == clickhouse.Native {
		opts.MaxOpenConns = config.GlobalConfig.ClickHouse.MaxOpenConns
		opts.MaxIdleConns = config.GlobalConfig.ClickHouse.MaxIdleConns
		opts.ConnMaxLifetime = time.Duration(config.GlobalConfig.ClickHouse.ConnMaxIdleTime) * time.Minute
	}
	orderId, err := connOrderId(ConnBase{
		Addr:     opts.Addr,
		Auth:     opts.Auth,
		Protocol: opt.Protocol,
		TLS:      opts.TLS != nil,
	})
	if err != nil {
		return nil, err
	}
	if !opt.BypassPool {
		if v, ok := ConnectPool.Load(host); ok {
			c := v.(Connection)
			if c.orderId == orderId {
				if err := c.conn.PingWithCtx(ctx); err == nil {
					return c.conn, nil
				}
			}
			// Reached here either because Ping() failed (the cluster went
			// offline) or because the orderId no longer matches (the cluster's
			// Protocol/Secure/Auth changed). Both cases discard this connection,
			// so it must be closed or its socket and goroutines leak - nothing
			// else holds a reference to it once it leaves the pool.
			//
			// Deleting is not optional and must happen here, not by relying on
			// the ConnectPool.Store further down: reconnecting to a cluster that
			// is still offline returns early, so the entry would survive while
			// pointing at an already-closed connection. The next call would then
			// load it and close it a second time.
			ConnectPool.Delete(host)
			_ = c.conn.Close()
		}
	}
	conn := Conn{
		h:        host,
		addr:     net.JoinHostPort(host, fmt.Sprint(opt.Port)),
		protocol: opt.Protocol,
		ctx:      context.Background(),
	}
	if opt.Protocol == clickhouse.HTTP {
		db := clickhouse.OpenDB(&opts)
		err := db.PingContext(ctx)
		if err != nil {
			db.Close()
			return nil, err
		}
		db.SetMaxOpenConns(config.GlobalConfig.ClickHouse.MaxOpenConns)
		db.SetMaxIdleConns(config.GlobalConfig.ClickHouse.MaxIdleConns)
		db.SetConnMaxLifetime(time.Duration(config.GlobalConfig.ClickHouse.ConnMaxIdleTime) * time.Minute)

		conn.db = db
	} else {
		c, err := clickhouse.Open(&opts)
		if err != nil {
			return nil, err
		}
		err = c.Ping(ctx)
		if err != nil {
			c.Close()
			return nil, err
		}
		conn.c = c
	}
	if !opt.BypassPool {
		ConnectPool.Store(host, Connection{
			opts:    opts,
			orderId: orderId,
			conn:    &conn,
		})
	}
	return &conn, nil
}

func CloseConns(hosts []string) {
	for _, host := range hosts {
		conn, ok := ConnectPool.LoadAndDelete(host)
		if ok {
			_ = conn.(Connection).conn.Close()
		}
	}
}

func GetConnection(host string) *Conn {
	if v, ok := ConnectPool.Load(host); ok {
		conn := v.(Connection).conn
		err := conn.Ping()
		if err == nil {
			return conn
		} else {
			conn.Close()
		}
	}
	return nil
}

func GetMergeTreeTables(engine string, database string, conn *Conn) ([]string, map[string][]string, error) {
	var rows *Rows
	var databases []string
	var err error
	dbtables := make(map[string][]string)
	query := fmt.Sprintf("SELECT DISTINCT  database, name FROM system.tables WHERE (match(engine, '%s')) AND (database NOT IN ('system', 'information_schema', 'INFORMATION_SCHEMA') AND name NOT LIKE '.inner%%')", EscapeSQLString(engine))
	if database != "" {
		query += fmt.Sprintf(" AND database = '%s'", EscapeSQLString(database))
	}
	query += " ORDER BY database"
	log.Logger.Debugf("query: %s", query)
	if rows, err = conn.Query(query); err != nil {
		err = errors.Wrapf(err, "")
		return nil, nil, err
	}
	defer rows.Close()
	var tables []string
	var predbname string
	for rows.Next() {
		var database, name string
		if err = rows.Scan(&database, &name); err != nil {
			err = errors.Wrapf(err, "")
			return nil, nil, err
		}
		if database != predbname {
			if predbname != "" {
				dbtables[predbname] = tables
				databases = append(databases, predbname)
			}
			tables = []string{}
		}
		tables = append(tables, name)
		predbname = database
	}
	if predbname != "" {
		dbtables[predbname] = tables
		databases = append(databases, predbname)
	}
	return databases, dbtables, nil
}

func GetShardAvaliableHosts(conf *model.CKManClickHouseConfig) ([]string, error) {
	var hosts []string
	var lastErr error

	for _, shard := range conf.Shards {
		for _, replica := range shard.Replicas {
			_, err := ConnectClickHouse(replica.Ip, model.ClickHouseDefaultDB, conf.GetConnOption())
			if err == nil {
				hosts = append(hosts, replica.Ip)
				break
			} else {
				lastErr = err
			}
		}
	}
	if len(hosts) < len(conf.Shards) {
		log.Logger.Errorf("not all shard avaliable: %v", lastErr)
		return []string{}, lastErr
	}
	log.Logger.Debugf("hosts: %v", hosts)
	return hosts, nil
}

// pickAvailableSchemaSource 内部实现，接受 connFn 作为依赖以便测试。
func pickAvailableSchemaSource(
	conf *model.CKManClickHouseConfig,
	connFn func(host string, opt model.ConnetOption) error,
	exclude ...string,
) string {
	skip := make(map[string]struct{}, len(exclude))
	for _, e := range exclude {
		if e != "" {
			skip[e] = struct{}{}
		}
	}
	opt := conf.GetConnOption()
	for _, host := range conf.Hosts {
		if _, ok := skip[host]; ok {
			continue
		}
		if err := connFn(host, opt); err == nil {
			return host
		}
	}
	return ""
}

// PickAvailableSchemaSource 在 conf.Hosts 中按顺序挑第一个能连上 ClickHouse 的节点，
// 跳过 exclude 中列出的 IP。全部不可用返回空串。
func PickAvailableSchemaSource(conf *model.CKManClickHouseConfig, exclude ...string) string {
	return pickAvailableSchemaSource(conf, func(host string, opt model.ConnetOption) error {
		_, err := ConnectClickHouse(host, model.ClickHouseDefaultDB, opt)
		return err
	}, exclude...)
}

/*
v1 == v2 return 0
v1 > v2 return 1
v1 < v2 return -1
*/
func CompareClickHouseVersion(v1, v2 string) int {
	s1 := strings.Split(v1, ".")
	s2 := strings.Split(v2, ".")
	for i := 0; i < len(s1); i++ {
		if len(s2) <= i {
			break
		}
		if s1[i] == "x" || s2[i] == "x" {
			continue
		}
		f1, _ := strconv.Atoi(s1[i])
		f2, _ := strconv.Atoi(s2[i])
		if f1 > f2 {
			return 1
		} else if f1 < f2 {
			return -1
		}
	}
	return 0
}

const (
	PLAINTEXT = iota
	SHA256_HEX
	DOUBLE_SHA1_HEX
)

// echo -n "cyc2010" |sha256sum |tr -d "-"
// a40943925ca51a95de7d39bc8c31757207d53b5e7114e695c04db63b6868f3e1
func sha256sum(plaintext string) string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(plaintext)))
}

// echo -n "cyc2010" | sha1sum | tr -d '-' | xxd -r -p | sha1sum | tr -d '-'
// 812b8fad11eb25a3cf4cc2c54ae10a4948a0c25b
func hexsha1sum(plaintext string) string {
	sum := fmt.Sprintf("%x", sha1.Sum([]byte(plaintext)))
	xxd, _ := hex.DecodeString(sum)
	return fmt.Sprintf("%x", sha1.Sum(xxd))
}

func CkPassword(passwd string, algorithm int) string {
	var result string
	switch algorithm {
	case SHA256_HEX:
		result = sha256sum(passwd)
	case DOUBLE_SHA1_HEX:
		result = hexsha1sum(passwd)
	default:
		result = passwd
	}
	return result
}

func CkPasswdLabel(algorithm int) string {
	var result string
	switch algorithm {
	case SHA256_HEX:
		result = "password_sha256_hex"
	case DOUBLE_SHA1_HEX:
		result = "password_double_sha1_hex"
	default:
		result = "password"
	}
	return result
}

func CheckCkInstance(conf *model.CKManClickHouseConfig) error {
	for _, host := range conf.Hosts {
		cmd := "pidof clickhouse-server"
		sshOpts := SshOptions{
			User:             conf.SshUser,
			Password:         conf.SshPassword,
			Port:             conf.SshPort,
			Host:             host,
			NeedSudo:         conf.NeedSudo,
			AuthenticateType: conf.AuthenticateType,
		}
		result, err := RemoteExecute(sshOpts, cmd)
		if err == nil {
			if result != "" {
				return errors.Errorf("host %s already have another clickhouse-server running(pid = %s)", host, result)
			}
		}
	}
	return nil
}

func GetTableNames(conn *Conn, database, local, dist, cluster string, exists bool) (string, string, error) {
	if local == "" && dist == "" {
		return local, dist, fmt.Errorf("local table and dist table both empty")
	}
	if local != "" && dist != "" {
		return local, dist, nil
	}

	if exists {
		// will select distname or localname from database
		query := fmt.Sprintf(`SELECT
    name as dist,
    (extractAllGroups(engine_full, '(Distributed\\(\')(.*)\',\\s+\'(.*)\',\\s+\'(.*)\'(.*)')[1])[2] AS cluster,
    (extractAllGroups(engine_full, '(Distributed\\(\')(.*)\',\\s+\'(.*)\',\\s+\'(.*)\'(.*)')[1])[4] AS local
FROM system.tables
WHERE match(engine, 'Distributed') AND (database = '%s') AND ((dist = '%s') OR (local = '%s')) AND (cluster = '%s')`,
			EscapeSQLString(database), EscapeSQLString(dist), EscapeSQLString(local), EscapeSQLString(cluster))
		log.Logger.Debug(query)
		rows, err := conn.Query(query)
		if err != nil {
			return local, dist, err
		}
		for rows.Next() {
			rows.Scan(&dist, &cluster, &local)
		}
	} else {
		dist = TernaryExpression(local == "", dist, ClickHouseDistributedTablePrefix+local).(string)
		local = TernaryExpression(local == "", ClickHouseLocalTablePrefix+dist, local).(string)
	}

	return local, dist, nil
}
func Execute(conf *model.CKManClickHouseConfig, sql string) error {
	var wg sync.WaitGroup
	var lastErr error
	wg.Add(len(conf.Hosts))
	for _, h := range conf.Hosts {
		defer wg.Done()
		go func(host string) {
			conn, err := ConnectClickHouse(host, model.ClickHouseDefaultDB, conf.GetConnOption())
			if err != nil {
				lastErr = errors.Wrap(err, host)
				return
			}
			if err = conn.Exec(sql); err != nil {
				lastErr = errors.Wrap(err, host)
				return
			}
		}(h)
	}
	wg.Wait()

	return lastErr
}

func WithAlterSync(version string) string {
	if CompareClickHouseVersion(version, "23.3") >= 0 {
		return "SETTINGS alter_sync = 0"
	}
	return ""
}

func CheckTable(conn *Conn, database, table string) error {
	query := fmt.Sprintf("DESC `%s`.`%s`", database, table)
	_, err := conn.Query(query)
	if err != nil && ExceptionAS(err, UNKNOWN_TABLE) {
		return err
	}
	return nil
}
