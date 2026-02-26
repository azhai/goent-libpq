package libpq

import (
	"context"
	"database/sql"
	"fmt"
	"strconv"
	"time"

	"github.com/azhai/goent"
	"github.com/azhai/goent/model"
	_ "github.com/lib/pq"
)

type Rows struct {
	sql.Rows
}

func (rs *Rows) Close() error {
	if err := rs.Rows.Close(); err != nil {
		return err
	}
	return rs.Err()
}

// Driver implements the PostgreSQL database driver using pgx.
type Driver struct {
	dsn string
	sql *sql.DB
	config
}

func (dr *Driver) GetDatabaseConfig() *model.DatabaseConfig {
	return &dr.config.DatabaseConfig
}

type config struct {
	model.DatabaseConfig
	MigratePath string
}

// Config contains PostgreSQL driver configuration options.
type Config struct {
	Logger           model.Logger
	IncludeArguments bool          // include all arguments used on query
	QueryThreshold   time.Duration // query threshold to warning on slow queries

	MigratePath string // output sql file, if defined the driver will not auto apply the migration.
}

func NewConfig(c Config) config {
	return config{
		DatabaseConfig: model.DatabaseConfig{
			Logger:           c.Logger,
			IncludeArguments: c.IncludeArguments,
			QueryThreshold:   c.QueryThreshold,
		},
		MigratePath: c.MigratePath,
	}
}

func Open(dsn string, c config) (driver *Driver) {
	return &Driver{
		dsn:    dsn,
		config: c,
	}
}

func OpenDSN(dsn string) (driver *Driver) {
	return Open(dsn, NewConfig(Config{}))
}

func (dr *Driver) AddLogger(logger model.Logger, err error) error {
	if logger != nil {
		dr.config.Logger = logger
		dr.config.IncludeArguments = true
	}
	return err
}

func (dr *Driver) Init() error {
	var err error
	dr.sql, err = sql.Open("postgres", dr.dsn)
	if err != nil {
		// logged by goe
		return err
	}

	return dr.sql.PingContext(context.Background())
}

func (dr *Driver) KeywordHandler(s string) string {
	return keywordHandler(s)
}

func keywordHandler(s string) string {
	return fmt.Sprintf(`"%s"`, s)
}

func (dr *Driver) FormatTableName(schema, table string) string {
	if schema != "" {
		return keywordHandler(schema) + "." + keywordHandler(table)
	}
	return keywordHandler(table)
}

func (dr *Driver) SupportsReturning() bool {
	return true
}

func (dr *Driver) Name() string {
	return "PostgreSQL"
}

func (dr *Driver) Stats() sql.DBStats {
	return dr.sql.Stats()
}

func (dr *Driver) Close() error {
	dr.sql.Close()
	return nil
}

var errMap = map[string][]error{
	"23505": {goent.ErrBadRequest, goent.ErrUniqueValue},
	"23503": {goent.ErrBadRequest, goent.ErrForeignKey},
}

type wrapErrors struct {
	msg  string
	errs []error
}

func (e *wrapErrors) Error() string {
	return "goent: " + e.msg
}

func (e *wrapErrors) Unwrap() []error {
	return e.errs
}

func (dr *Driver) ErrorTranslator() func(err error) error {
	return func(err error) error {
		// if myErr, ok := err.(*Error); ok {
		// 	return &wrapErrors{msg: myErr.Error(), errs: append(errMap[myErr.Code], err)}
		// }
		return err
	}
}

func (dr *Driver) NewConnection() model.Connection {
	return Connection{sql: dr.sql, config: dr.config}
}

type Connection struct {
	config config
	sql    *sql.DB
}

func (c Connection) QueryContext(ctx context.Context, query *model.Query) (model.Rows, error) {
	rows, err := c.sql.QueryContext(ctx, query.RawSql, query.Arguments...)
	return rows, err
}

func (c Connection) QueryRowContext(ctx context.Context, query *model.Query) model.Row {
	return c.sql.QueryRowContext(ctx, query.RawSql, query.Arguments...)
}

func (c Connection) ExecContext(ctx context.Context, query *model.Query) error {
	_, err := c.sql.ExecContext(ctx, query.RawSql, query.Arguments...)
	return err
}

func (dr *Driver) NewTransaction(ctx context.Context, opts *sql.TxOptions) (model.Transaction, error) {
	tx, err := dr.sql.BeginTx(ctx, opts)
	return Transaction{tx: tx, config: dr.config}, err
}

type Transaction struct {
	config config
	tx     *sql.Tx
	saves  int64
}

func (t Transaction) QueryContext(ctx context.Context, query *model.Query) (model.Rows, error) {
	rows, err := t.tx.QueryContext(ctx, query.RawSql, query.Arguments...)
	return rows, err
}

func (t Transaction) QueryRowContext(ctx context.Context, query *model.Query) model.Row {
	return t.tx.QueryRowContext(ctx, query.RawSql, query.Arguments...)
}

func (t Transaction) ExecContext(ctx context.Context, query *model.Query) error {
	_, err := t.tx.ExecContext(ctx, query.RawSql, query.Arguments...)
	return err
}

func (t Transaction) Commit() error {
	err := t.tx.Commit()
	if err != nil {
		// goe can't log
		ctx := context.TODO()
		return t.config.ErrorHandler(ctx, err)
	}
	return nil
}

func (t Transaction) Rollback() error {
	err := t.tx.Rollback()
	if err != nil {
		// goe can't log
		ctx := context.TODO()
		return t.config.ErrorHandler(ctx, err)
	}
	return nil
}

type SavePoint struct {
	name string
	tx   Transaction
}

func (t Transaction) SavePoint() (model.SavePoint, error) {
	t.saves++
	point := "sp_" + strconv.FormatInt(t.saves, 10)
	ctx := context.TODO()
	_, err := t.tx.ExecContext(ctx, "SAVEPOINT "+point)
	if err != nil {
		// goe can't log
		return nil, t.config.ErrorHandler(ctx, err)
	}
	return SavePoint{point, t}, nil
}

func (s SavePoint) Rollback() error {
	ctx := context.TODO()
	_, err := s.tx.tx.ExecContext(ctx, "ROLLBACK TO SAVEPOINT "+s.name)
	if err != nil {
		// goe can't log
		return s.tx.config.ErrorHandler(ctx, err)
	}
	return nil
}

func (s SavePoint) Commit() error {
	ctx := context.TODO()
	_, err := s.tx.tx.ExecContext(ctx, "RELEASE SAVEPOINT "+s.name)
	if err != nil {
		// goe can't log
		return s.tx.config.ErrorHandler(ctx, err)
	}
	return nil
}
