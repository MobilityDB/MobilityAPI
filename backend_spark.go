//go:build spark

// sparkBackend is the MobilitySpark (Apache Spark) engine over Spark Connect,
// selected by a spark:// DSN and built only under -tags spark. The same Go
// response assembly and the same canonical SQL serve it; per-engine the SQL is
// translated to the Spark idiom (dialect_spark.go): identifiers take Spark's
// quoting and $N placeholders inline, since Spark Connect's Sql takes no bind
// parameters. Spark holds one function per name, so the tier calls a function the
// catalog renames for such an engine by that name (#sqlFn). Spark Connect has no
// transactions, so Begin returns a pass-through.
package main

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"reflect"
	"strconv"
	"strings"
	"sync"

	"github.com/apache/spark-connect-go/v35/spark/client/channel"
	"github.com/apache/spark-connect-go/v35/spark/sparkerrors"
	"github.com/apache/spark-connect-go/v35/spark/sql"
	"github.com/apache/spark-connect-go/v35/spark/sql/types"
	"golang.org/x/oauth2"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/credentials/oauth"
)

// sparkMaxMessage is the size of the largest message of Spark Connect the tier
// takes and sends, the one PySpark's client states (GRPC_MAX_MESSAGE_LENGTH_DEFAULT).
// Spark answers a row in one message, and the value of a long trip exceeds the
// 4 MiB gRPC takes by default.
const sparkMaxMessage = 128 << 20

// sparkChannel is the connection channel.BaseBuilder describes, opened with
// #sparkMaxMessage: its Build takes no option of gRPC. As there, a connection
// string that holds a token opens a TLS connection which sends it.
type sparkChannel struct{ *channel.BaseBuilder }

func (c sparkChannel) Build(context.Context) (*grpc.ClientConn, error) {
	opts := []grpc.DialOption{
		grpc.WithAuthority(c.Host()),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(sparkMaxMessage),
			grpc.MaxCallSendMsgSize(sparkMaxMessage)),
	}
	if c.Token() == "" {
		opts = append(opts, grpc.WithTransportCredentials(insecure.NewCredentials()))
	} else {
		token := oauth2.StaticTokenSource(&oauth2.Token{AccessToken: c.Token(), TokenType: "bearer"})
		opts = append(opts, grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{})),
			grpc.WithPerRPCCredentials(oauth.TokenSource{TokenSource: token}))
	}
	return grpc.NewClient(net.JoinHostPort(c.Host(), strconv.Itoa(c.Port())), opts...)
}

// sparkConnection is a #sparkChannel that is open already, over which each session
// of #sparkBackend is built, so a session that replaces another opens no connection.
type sparkConnection struct {
	sparkChannel
	conn *grpc.ClientConn
}

func (c sparkConnection) Build(context.Context) (*grpc.ClientConn, error) { return c.conn, nil }

func openSpark(dsn string) (Backend, error) {
	remote := "sc://" + strings.TrimPrefix(dsn, "spark://")
	base, err := channel.NewBuilder(remote)
	if err != nil {
		return nil, err
	}
	conn, err := sparkChannel{base}.Build(context.Background())
	if err != nil {
		return nil, err
	}
	sessions := sql.NewSessionBuilder().Remote(remote).
		WithChannelBuilder(sparkConnection{sparkChannel{base}, conn})
	b := &sparkBackend{conn: conn, open: sessions.Build}
	if _, err := b.session(context.Background(), nil); err != nil {
		conn.Close()
		return nil, err
	}
	return b, nil
}

// sparkBackend runs every statement in one session of Spark Connect. Spark closes
// a session nothing has used for an hour (spark.connect.session.manager.
// defaultSessionTimeout), after which open builds the next one (#session).
type sparkBackend struct {
	conn *grpc.ClientConn
	open func(context.Context) (sql.SparkSession, error)
	mu   sync.Mutex
	s    sql.SparkSession
}

// session answers the session of the backend, a new one when the session is the
// one given as closed, which is nil before the first. Statements that meet the same
// closed session at once open one session among them.
func (b *sparkBackend) session(ctx context.Context, closed sql.SparkSession) (sql.SparkSession, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.s != closed {
		return b.s, nil
	}
	s, err := b.open(ctx)
	if err != nil {
		return nil, err
	}
	// The session in UTC, as #openBackend pins each PostgreSQL connection and
	// #openDuck each DuckDB one: Spark writes the text of a timestamp in the zone
	// of its session, without the offset (#utcTimestampText)
	if _, err := collectSpark(ctx, s, "SET TIME ZONE 'UTC'"); err != nil {
		return nil, err
	}
	b.s = s
	return s, nil
}

// run answers the rows of a statement. Spark refuses a statement of a session it
// has closed before it runs it, so the statement runs once, in the next session.
func (b *sparkBackend) run(ctx context.Context, q string) ([]types.Row, error) {
	b.mu.Lock()
	s := b.s
	b.mu.Unlock()
	rows, err := collectSpark(ctx, s, q)
	if !sparkSessionClosed(err) {
		return rows, err
	}
	if s, err = b.session(ctx, s); err != nil {
		return nil, err
	}
	return collectSpark(ctx, s, q)
}

func collectSpark(ctx context.Context, s sql.SparkSession, q string) ([]types.Row, error) {
	df, err := s.Sql(ctx, q)
	if err != nil {
		return nil, err
	}
	return df.Collect(ctx)
}

// sparkSessionClosed reports whether Spark refused a statement as one of a session
// it has closed.
func sparkSessionClosed(err error) bool {
	var refused *sparkerrors.SparkError
	return errors.As(err, &refused) && refused.ErrorClass == "INVALID_HANDLE.SESSION_CLOSED"
}

// holdsOneFunctionPerName marks Spark as an engine of #oneFunctionPerName, so
// #sqlFn calls a function the catalog renames for it by that name.
func (b *sparkBackend) holdsOneFunctionPerName() {}

func (b *sparkBackend) prep(q string, a []any) string { return inlineParams(rewriteSparkSQL(q), a) }

func (b *sparkBackend) Query(ctx context.Context, q string, a ...any) (Rows, error) {
	rs, err := b.run(ctx, b.prep(q, a))
	if err != nil {
		return nil, err
	}
	return &sparkRows{rows: rs, i: -1}, nil
}
func (b *sparkBackend) QueryRow(ctx context.Context, q string, a ...any) Row {
	rows, err := b.Query(ctx, q, a...)
	return sparkRow{rows: rows, err: err}
}
func (b *sparkBackend) Exec(ctx context.Context, q string, a ...any) (int64, error) {
	_, err := b.run(ctx, b.prep(q, a))
	return 0, err
}
func (b *sparkBackend) Begin(ctx context.Context) (Tx, error) { return sparkTx{b}, nil }
func (b *sparkBackend) Ping(ctx context.Context) error {
	_, err := b.run(ctx, "SELECT 1")
	return err
}
func (b *sparkBackend) Close() { b.conn.Close() }

// writesTimestampTextInUTC marks Spark as an engine of #utcTimestampText.
func (b *sparkBackend) writesTimestampTextInUTC() {}

type sparkRows struct {
	rows []types.Row
	i    int
}

func (r *sparkRows) Next() bool          { r.i++; return r.i < len(r.rows) }
func (r *sparkRows) Scan(d ...any) error { return scanSparkRow(r.rows[r.i], d) }
func (r *sparkRows) Close()              {}
func (r *sparkRows) Err() error          { return nil }

type sparkRow struct {
	rows Rows
	err  error
}

func (r sparkRow) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	if !r.rows.Next() {
		return ErrNoRows
	}
	return r.rows.Scan(dest...)
}

// sparkTx is a pass-through: Spark Connect has no transactions.
type sparkTx struct{ b *sparkBackend }

func (t sparkTx) Exec(ctx context.Context, q string, a ...any) (int64, error) {
	return t.b.Exec(ctx, q, a...)
}
func (t sparkTx) Query(ctx context.Context, q string, a ...any) (Rows, error) {
	return t.b.Query(ctx, q, a...)
}
func (t sparkTx) QueryRow(ctx context.Context, q string, a ...any) Row {
	return t.b.QueryRow(ctx, q, a...)
}
func (t sparkTx) Commit(ctx context.Context) error   { return nil }
func (t sparkTx) Rollback(ctx context.Context) error { return nil }

func scanSparkRow(row types.Row, dest []any) error {
	vals := row.Values()
	for i, d := range dest {
		var v any
		if i < len(vals) {
			v = vals[i]
		}
		assignSpark(d, v)
	}
	return nil
}

// assignSpark sets the scan destination *T (or **T for nullable columns) from a
// Spark value, converting across the numeric/string widths Spark returns.
func assignSpark(dest, v any) {
	rv := reflect.ValueOf(dest)
	if rv.Kind() != reflect.Ptr || rv.IsNil() {
		return
	}
	elem := rv.Elem()
	if elem.Kind() == reflect.Ptr { // **T nullable
		if v == nil {
			elem.Set(reflect.Zero(elem.Type()))
			return
		}
		p := reflect.New(elem.Type().Elem())
		assignSpark(p.Interface(), v)
		elem.Set(p)
		return
	}
	if v == nil {
		return
	}
	src := reflect.ValueOf(v)
	switch elem.Kind() {
	case reflect.String:
		if src.Kind() == reflect.String {
			elem.SetString(src.String())
		}
	case reflect.Int, reflect.Int32, reflect.Int64:
		if src.CanInt() {
			elem.SetInt(src.Int())
		} else if src.CanFloat() {
			elem.SetInt(int64(src.Float()))
		}
	case reflect.Float32, reflect.Float64:
		if src.CanFloat() {
			elem.SetFloat(src.Float())
		} else if src.CanInt() {
			elem.SetFloat(float64(src.Int()))
		}
	case reflect.Slice: // []byte
		if b, ok := v.([]byte); ok {
			elem.SetBytes(b)
		} else if s, ok := v.(string); ok {
			elem.SetBytes([]byte(s))
		}
	}
}
