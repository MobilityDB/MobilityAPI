// Backend is the engine-neutral database seam the OGC tier runs over. The tier
// holds no engine-specific type: it calls named MEOS/MobilityDB functions
// through portable SQL and reads rows through this interface, so a second MEOS
// engine (e.g. MobilityDuck over DuckDB) is added by implementing Backend, not
// by touching the handlers.
package main

import (
	"context"
	"errors"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// ErrNoRows is the engine-neutral "no rows" sentinel; each backend maps its
// driver's no-rows error onto it so handlers test one value.
var ErrNoRows = errors.New("no rows in result set")

// Row, Rows and Tx mirror the minimal shapes the handlers use.
type Row interface {
	Scan(dest ...any) error
}
type Rows interface {
	Next() bool
	Scan(dest ...any) error
	Close()
	Err() error
}
type Tx interface {
	Exec(ctx context.Context, sql string, args ...any) (int64, error)
	Query(ctx context.Context, sql string, args ...any) (Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) Row
	Commit(ctx context.Context) error
	Rollback(ctx context.Context) error
}

// Backend is one MEOS-backed engine. Exec returns the affected-row count.
type Backend interface {
	QueryRow(ctx context.Context, sql string, args ...any) Row
	Query(ctx context.Context, sql string, args ...any) (Rows, error)
	Exec(ctx context.Context, sql string, args ...any) (int64, error)
	Begin(ctx context.Context) (Tx, error)
	Ping(ctx context.Context) error
	Close()
}

// oneFunctionPerName is a Backend whose engine holds one function per name, so
// it calls a function by the alternative name the catalog states where the engine
// cannot hold the SQL name (#sparkBackend: Spark's own transform(array, lambda)
// holds transform).
type oneFunctionPerName interface{ holdsOneFunctionPerName() }

// sqlFn is the name the tier calls the SQL function fn by, over a first argument
// of the SQL type arg, on the engine it serves: fn itself, as MobilityDB and
// MobilityDuck hold it, or on an engine holding one function per name the name the
// catalog states for it (altSQLNames, generated as #temporalTypes is: transform
// over an stbox is stboxTransform there).
func sqlFn(fn, arg string) string {
	if _, ok := db.(oneFunctionPerName); ok {
		if a := altSQLNames[fn][arg]; a != "" {
			return a
		}
	}
	return fn
}

// operatorCall writes the SQL operator op between a, of the SQL type left, and b,
// of the SQL type right, as the function MobilityDB declares behind it
// (operatorFns, generated as #temporalTypes is: && over a tgeompoint and an stbox
// is stboxOverlaps), which every engine reads, as Spark holds no SQL operator.
// MobilityDB answers that function on the index the operator uses, through the
// support function it declares for it. A pair MobilityDB declares no function for
// is written as the operator, which the engine refuses as it refuses the pair.
func operatorCall(op, left, right, a, b string) string {
	if fn := operatorFns[op][[2]string{left, right}]; fn != "" {
		return sqlFn(fn, left) + "(" + a + ", " + b + ")"
	}
	return a + " " + op + " " + b
}

// castCall writes the cast of x, of the SQL type from, to the SQL type to as the
// function MobilityDB declares the cast with (castFns, generated as #operatorFns
// is: the cast of an stbox to a geometry is geometry(stbox)), which every engine
// reads, as Spark's CAST holds none of MobilityDB's types. A cast MobilityDB
// declares with no function is written as the cast.
func castCall(x, from, to string) string {
	if fn := castFns[[2]string{from, to}]; fn != "" {
		return sqlFn(fn, from) + "(" + x + ")"
	}
	return "CAST(" + x + " AS " + to + ")"
}

// openBackend selects the engine from the DSN scheme. Today every DSN is
// PostgreSQL/MobilityDB; the scheme switch is where MobilityDuck plugs in.
func openBackend(dsn string) (Backend, error) {
	if strings.HasPrefix(dsn, "duckdb:") {
		return openDuck(dsn)
	}
	if strings.HasPrefix(dsn, "spark:") {
		return openSpark(dsn)
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, err
	}
	cfg.MaxConns = int32(envInt("MFAPI_MAXCONNS", 16))
	// AIS and other moving-feature timestamps are UTC; pin every connection to
	// UTC and ISO datestyle so asMFJSON serializes ISO 8601 UTC datetimes
	// regardless of the server's locale.
	if cfg.ConnConfig.RuntimeParams == nil {
		cfg.ConnConfig.RuntimeParams = map[string]string{}
	}
	cfg.ConnConfig.RuntimeParams["timezone"] = "UTC"
	cfg.ConnConfig.RuntimeParams["datestyle"] = "ISO, YMD"
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		return nil, err
	}
	return &pgBackend{pool}, nil
}

// pgBackend is the PostgreSQL/MobilityDB engine over a pgx pool.
type pgBackend struct{ pool *pgxpool.Pool }

func (b *pgBackend) QueryRow(ctx context.Context, sql string, a ...any) Row {
	return pgRow{b.pool.QueryRow(ctx, sql, a...)}
}
func (b *pgBackend) Query(ctx context.Context, sql string, a ...any) (Rows, error) {
	return b.pool.Query(ctx, sql, a...)
}
func (b *pgBackend) Exec(ctx context.Context, sql string, a ...any) (int64, error) {
	ct, err := b.pool.Exec(ctx, sql, a...)
	return ct.RowsAffected(), err
}
func (b *pgBackend) Begin(ctx context.Context) (Tx, error) {
	tx, err := b.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return pgTx{tx}, nil
}
func (b *pgBackend) Ping(ctx context.Context) error { return b.pool.Ping(ctx) }
func (b *pgBackend) Close()                         { b.pool.Close() }

// pgRow maps pgx.ErrNoRows onto the neutral ErrNoRows.
type pgRow struct{ r pgx.Row }

func (r pgRow) Scan(dest ...any) error {
	if err := r.r.Scan(dest...); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNoRows
		}
		return err
	}
	return nil
}

type pgTx struct{ tx pgx.Tx }

func (t pgTx) Exec(ctx context.Context, sql string, a ...any) (int64, error) {
	ct, err := t.tx.Exec(ctx, sql, a...)
	return ct.RowsAffected(), err
}
func (t pgTx) Query(ctx context.Context, sql string, a ...any) (Rows, error) {
	return t.tx.Query(ctx, sql, a...)
}
func (t pgTx) QueryRow(ctx context.Context, sql string, a ...any) Row {
	return pgRow{t.tx.QueryRow(ctx, sql, a...)}
}
func (t pgTx) Commit(ctx context.Context) error   { return t.tx.Commit(ctx) }
func (t pgTx) Rollback(ctx context.Context) error { return t.tx.Rollback(ctx) }
