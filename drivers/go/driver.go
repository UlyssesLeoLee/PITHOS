// Package polydb provides a PostgreSQL-compatible driver for PolyDB
// implementing the database/sql/driver interface.
package polydb

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgpassfile"
	"crypto/tls"
)

// Driver implements database/sql/driver.Driver
type Driver struct{}

// Open opens a new connection to the database.
// The name parameter is a DSN in the format:
//   postgres://user:***@host:port/database?sslmode=require&connect_timeout=10
//   or keyword=value format: host=localhost port=5432 user=postgres password=*** dbname=polydb sslmode=require
func (d *Driver) Open(name string) (driver.Conn, error) {
	config, err := ParseConfig(name)
	if err != nil {
		return nil, err
	}

	conn, err := newConn(config)
	if err != nil {
		return nil, err
	}

	return conn, nil
}

// ParseConfig parses a connection string into a Config.
func ParseConfig(name string) (*Config, error) {
	// First try to parse as a URL
	if strings.HasPrefix(name, "postgres://") || strings.HasPrefix(name, "postgresql://") {
		return parseURL(name)
	}

	// Try keyword=value format
	return parseKeyValue(name)
}

func parseURL(urlStr string) (*Config, error) {
	// Use pgx to parse the URL
	pgxConfig, err := pgx.ParseConfig(urlStr)
	if err != nil {
		return nil, fmt.Errorf("failed to parse connection URL: %w", err)
	}

	return configFromPgx(pgxConfig), nil
}

func parseKeyValue(kv string) (*Config, error) {
	// Use pgx to parse keyword=value format
	pgxConfig, err := pgx.ParseConfig(kv)
	if err != nil {
		return nil, fmt.Errorf("failed to parse connection string: %w", err)
	}

	return configFromPgx(pgxConfig), nil
}

func configFromPgx(pgxConfig *pgx.ConnConfig) *Config {
	config := &Config{
		Host:           pgxConfig.Host,
		Port:           pgxConfig.Port,
		Database:       pgxConfig.Database,
		User:           pgxConfig.User,
		Password:       pgxConfig.Password,
		ConnectTimeout: pgxConfig.ConnectTimeout,
		RuntimeParams:  pgxConfig.RuntimeParams,
		TLSConfig:      pgxConfig.TLSConfig,
	}

	// Apply pgpassfile if no password provided
	if config.Password == "" {
		if pass := lookupPGPass(config.Host, strconv.Itoa(int(config.Port)), config.Database, config.User); pass != "" {
			config.Password = pass
		}
	}

	return config
}

// lookupPGPass looks up password in .pgpass file
func lookupPGPass(host, port, database, user string) string {
	homeDir, err := os.UserHomeDir()
	if err != nil {
		return ""
	}

	pgPassPath := filepath.Join(homeDir, ".pgpass")
	passfile, err := pgpassfile.ReadPassfile(pgPassPath)
	if err != nil {
		return ""
	}

	return passfile.FindPassword(host, port, database, user)
}

// Config holds connection configuration.
type Config struct {
	Host           string
	Port           uint16
	Database       string
	User           string
	Password       string
	ConnectTimeout time.Duration
	RuntimeParams  map[string]string
	TLSConfig      *tls.Config
}

// Dialer is a function that creates a network connection.
// This allows for custom dialers (e.g., for proxies, Unix sockets).
type Dialer func(ctx context.Context, network, address string) (net.Conn, error)

// DefaultDialer uses net.Dialer with reasonable defaults.
var DefaultDialer = (&net.Dialer{
	Timeout:   30 * time.Second,
	KeepAlive: 30 * time.Second,
}).DialContext

// connector implements driver.Connector for connection pooling.
type connector struct {
	config *Config
	dialer Dialer
}

func (c *connector) Connect(ctx context.Context) (driver.Conn, error) {
	return newConnWithDialer(ctx, c.config, c.dialer)
}

func (c *connector) Driver() driver.Driver {
	return &Driver{}
}

// Connector returns a driver.Connector for use with sql.OpenDB.
// This enables connection pooling via database/sql's built-in pool.
func Connector(dsn string) (driver.Connector, error) {
	config, err := ParseConfig(dsn)
	if err != nil {
		return nil, err
	}
	return &connector{config: config, dialer: DefaultDialer}, nil
}

// ConnectorWithConfig returns a driver.Connector from a Config.
func ConnectorWithConfig(config *Config) driver.Connector {
	return &connector{config: config, dialer: DefaultDialer}
}

// ConnectorWithDialer returns a driver.Connector with a custom dialer.
func ConnectorWithDialer(config *Config, dialer Dialer) driver.Connector {
	return &connector{config: config, dialer: dialer}
}

// conn implements driver.Conn, driver.ConnPrepareContext,
// driver.ConnBeginTx, driver.ExecerContext, driver.QueryerContext,
// driver.Pinger, driver.SessionResetter, and driver.Validator.
type conn struct {
	mu       sync.Mutex
	pgConn   *pgx.Conn
	config   *Config
	closed   bool
	prepared map[string]*pgconn.StatementDescription
}

func newConn(config *Config) (driver.Conn, error) {
	return newConnWithDialer(context.Background(), config, DefaultDialer)
}

func newConnWithDialer(ctx context.Context, config *Config, dialer Dialer) (driver.Conn, error) {
	// Build connection string from config
	connStr := config.toConnString()

	// Parse with pgx
	pgxConfig, err := pgx.ParseConfig(connStr)
	if err != nil {
		return nil, fmt.Errorf("failed to parse connection config: %w", err)
	}

	// Apply custom dialer
	pgxConfig.DialFunc = func(ctx context.Context, network, addr string) (net.Conn, error) {
		return dialer(ctx, network, addr)
	}

	// Apply TLS config
	if config.TLSConfig != nil {
		pgxConfig.TLSConfig = config.TLSConfig
	}

	pgConn, err := pgx.ConnectConfig(ctx, pgxConfig)
	if err != nil {
		return nil, fmt.Errorf("failed to connect: %w", err)
	}

	c := &conn{
		pgConn:   pgConn,
		config:   config,
		prepared: make(map[string]*pgconn.StatementDescription),
	}

	return c, nil
}

func (c *Config) toConnString() string {
	var parts []string

	if c.Host != "" {
		parts = append(parts, "host="+c.Host)
	}
	if c.Port != 0 {
		parts = append(parts, "port="+strconv.Itoa(int(c.Port)))
	}
	if c.Database != "" {
		parts = append(parts, "dbname="+c.Database)
	}
	if c.User != "" {
		parts = append(parts, "user="+c.User)
	}
	if c.Password != "" {
		parts = append(parts, "password="+c.Password)
	}
	if c.ConnectTimeout > 0 {
		parts = append(parts, "connect_timeout="+strconv.Itoa(int(c.ConnectTimeout.Seconds())))
	}
	for k, v := range c.RuntimeParams {
		parts = append(parts, k+"="+v)
	}

	return strings.Join(parts, " ")
}

// Prepare returns a prepared statement.
func (c *conn) Prepare(query string) (driver.Stmt, error) {
	return c.PrepareContext(context.Background(), query)
}

// PrepareContext returns a prepared statement with context.
func (c *conn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.closed {
		return nil, driver.ErrBadConn
	}

	stmt, err := c.pgConn.Prepare(ctx, "", query)
	if err != nil {
		return nil, convertError(err)
	}

	c.prepared[query] = stmt

	return &stmtWrapper{conn: c, query: query, pgStmt: stmt}, nil
}

// Close closes the connection.
func (c *conn) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.closed {
		return nil
	}

	c.closed = true
	return c.pgConn.Close(context.Background())
}

// Begin starts a transaction.
func (c *conn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

// BeginTx starts a transaction with context and options.
func (c *conn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.closed {
		return nil, driver.ErrBadConn
	}

	var accessMode pgx.TxAccessMode
	if opts.ReadOnly {
		accessMode = pgx.ReadOnly
	} else {
		accessMode = pgx.ReadWrite
	}

	isoLevel := isolationLevelToPgx(opts.Isolation)

	tx, err := c.pgConn.BeginTx(ctx, pgx.TxOptions{
		IsoLevel:   isoLevel,
		AccessMode: accessMode,
	})
	if err != nil {
		return nil, convertError(err)
	}

	return &txWrapper{conn: c, tx: tx}, nil
}

// Exec executes a query without returning rows.
func (c *conn) Exec(query string, args []driver.Value) (driver.Result, error) {
	return c.ExecContext(context.Background(), query, args)
}

// ExecContext executes a query with context.
func (c *conn) ExecContext(ctx context.Context, query string, args []driver.Value) (driver.Result, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.closed {
		return nil, driver.ErrBadConn
	}

	pgArgs := make([]interface{}, len(args))
	for i, v := range args {
		pgArgs[i] = v
	}

	cmdTag, err := c.pgConn.Exec(ctx, query, pgArgs...)
	if err != nil {
		return nil, convertError(err)
	}

	return &result{rowsAffected: cmdTag.RowsAffected()}, nil
}

// Query executes a query that returns rows.
func (c *conn) Query(query string, args []driver.Value) (driver.Rows, error) {
	return c.QueryContext(context.Background(), query, args)
}

// QueryContext executes a query that returns rows with context.
func (c *conn) QueryContext(ctx context.Context, query string, args []driver.Value) (driver.Rows, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.closed {
		return nil, driver.ErrBadConn
	}

	pgArgs := make([]interface{}, len(args))
	for i, v := range args {
		pgArgs[i] = v
	}

	rows, err := c.pgConn.Query(ctx, query, pgArgs...)
	if err != nil {
		return nil, convertError(err)
	}

	return &rowsWrapper{rows: rows}, nil
}

// Ping checks if the connection is still alive.
func (c *conn) Ping(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.closed {
		return driver.ErrBadConn
	}

	return c.pgConn.Ping(ctx)
}

// ResetSession resets the session state.
func (c *conn) ResetSession(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.closed {
		return driver.ErrBadConn
	}

	// Reset session by discarding any pending state
	_, err := c.pgConn.Exec(ctx, "DISCARD ALL")
	return convertError(err)
}

// IsValid checks if the connection is valid.
func (c *conn) IsValid() bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	return !c.closed && !c.pgConn.IsClosed()
}

// stmtWrapper wraps a prepared statement.
type stmtWrapper struct {
	conn   *conn
	query  string
	pgStmt *pgconn.StatementDescription
	mu     sync.Mutex
	closed bool
}

func (s *stmtWrapper) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return nil
	}

	s.closed = true
	// Note: pgx doesn't require explicit statement deallocation
	// The statement will be cleaned up when the connection closes
	return nil
}

func (s *stmtWrapper) NumInput() int {
	return len(s.pgStmt.ParamOIDs)
}

func (s *stmtWrapper) Exec(args []driver.Value) (driver.Result, error) {
	return s.ExecContext(context.Background(), args)
}

func (s *stmtWrapper) ExecContext(ctx context.Context, args []driver.Value) (driver.Result, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return nil, driver.ErrBadConn
	}

	pgArgs := make([]interface{}, len(args))
	for i, v := range args {
		pgArgs[i] = v
	}

	cmdTag, err := s.conn.pgConn.Exec(ctx, s.query, pgArgs...)
	if err != nil {
		return nil, convertError(err)
	}

	return &result{rowsAffected: cmdTag.RowsAffected()}, nil
}

func (s *stmtWrapper) Query(args []driver.Value) (driver.Rows, error) {
	return s.QueryContext(context.Background(), args)
}

func (s *stmtWrapper) QueryContext(ctx context.Context, args []driver.Value) (driver.Rows, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return nil, driver.ErrBadConn
	}

	pgArgs := make([]interface{}, len(args))
	for i, v := range args {
		pgArgs[i] = v
	}

	rows, err := s.conn.pgConn.Query(ctx, s.query, pgArgs...)
	if err != nil {
		return nil, convertError(err)
	}

	return &rowsWrapper{rows: rows}, nil
}

// rowsWrapper wraps pgx.Rows.
type rowsWrapper struct {
	rows   pgx.Rows
	closed bool
}

func (r *rowsWrapper) Columns() []string {
	fields := r.rows.FieldDescriptions()
	names := make([]string, len(fields))
	for i, f := range fields {
		names[i] = f.Name
	}
	return names
}

func (r *rowsWrapper) Close() error {
	if r.closed {
		return nil
	}
	r.closed = true
	r.rows.Close()
	return nil
}

func (r *rowsWrapper) Next(dest []driver.Value) error {
	if r.closed {
		return driver.ErrBadConn
	}

	if !r.rows.Next() {
		if err := r.rows.Err(); err != nil {
			return convertError(err)
		}
		return io.EOF
	}

	values, err := r.rows.Values()
	if err != nil {
		return convertError(err)
	}

	for i, v := range values {
		dest[i] = v
	}

	return nil
}

func (r *rowsWrapper) HasNextResultSet() bool {
	return false
}

func (r *rowsWrapper) NextResultSet() error {
	return io.EOF
}

// result implements driver.Result.
type result struct {
	rowsAffected int64
}

func (r *result) LastInsertId() (int64, error) {
	return 0, errors.New("LastInsertId not supported")
}

func (r *result) RowsAffected() (int64, error) {
	return r.rowsAffected, nil
}

// txWrapper wraps a pgx transaction.
type txWrapper struct {
	conn   *conn
	tx     pgx.Tx
	mu     sync.Mutex
	closed bool
}

func (t *txWrapper) Commit() error {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.closed {
		return driver.ErrBadConn
	}

	t.closed = true
	return convertError(t.tx.Commit(context.Background()))
}

func (t *txWrapper) Rollback() error {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.closed {
		return driver.ErrBadConn
	}

	t.closed = true
	return convertError(t.tx.Rollback(context.Background()))
}

// convertError converts pgx errors to standard errors.
func convertError(err error) error {
	if err == nil {
		return nil
	}

	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return &Error{
			Code:       pgErr.Code,
			Message:    pgErr.Message,
			Detail:     pgErr.Detail,
			Hint:       pgErr.Hint,
			Position:   strconv.Itoa(int(pgErr.Position)),
			Where:      pgErr.Where,
			Schema:     pgErr.SchemaName,
			Table:      pgErr.TableName,
			Column:     pgErr.ColumnName,
			Type:       pgErr.DataTypeName,
			Constraint: pgErr.ConstraintName,
			File:       pgErr.File,
			Line:       pgErr.Line,
			Routine:    pgErr.Routine,
		}
	}

	// Check for context cancellation
	if errors.Is(err, context.Canceled) {
		return err
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return err
	}

	// Check for connection errors
	var netErr net.Error
	if errors.As(err, &netErr) {
		return driver.ErrBadConn
	}

	return err
}

// Error represents a PolyDB/PostgreSQL error.
type Error struct {
	Code       string
	Message    string
	Detail     string
	Hint       string
	Position   string
	Where      string
	Schema     string
	Table      string
	Column     string
	Type       string
	Constraint string
	File       string
	Line       int32
	Routine    string
}

func (e *Error) Error() string {
	return fmt.Sprintf("polydb: %s: %s", e.Code, e.Message)
}

// CopyFrom creates a COPY FROM statement for bulk data loading.
// This provides a pgx.CopyFrom style API.
func (c *conn) CopyFrom(ctx context.Context, tableName string, columns []string, rowSrc pgx.CopyFromSource) (int64, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.closed {
		return 0, driver.ErrBadConn
	}

	return c.pgConn.CopyFrom(ctx, pgx.Identifier{tableName}, columns, rowSrc)
}

// isolationLevelToPgx converts sql isolation level to pgx isolation level string.
func isolationLevelToPgx(level driver.IsolationLevel) pgx.TxIsoLevel {
	switch level {
	case driver.IsolationLevel(1): // sql.LevelReadUncommitted
		return pgx.ReadUncommitted
	case driver.IsolationLevel(2): // sql.LevelReadCommitted
		return pgx.ReadCommitted
	case driver.IsolationLevel(4): // sql.LevelRepeatableRead
		return pgx.RepeatableRead
	case driver.IsolationLevel(6): // sql.LevelSerializable
		return pgx.Serializable
	default:
		return pgx.ReadCommitted // Default to read committed
	}
}

// ParseDSN parses a DSN string into a Config without connecting.
func ParseDSN(dsn string) (*Config, error) {
	return ParseConfig(dsn)
}

// RegisterDriver registers the driver with database/sql.
// This is called automatically when the package is imported.
func init() {
	// Driver is registered via sql.Register in the _import.go file
}