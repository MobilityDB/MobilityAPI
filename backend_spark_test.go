//go:build spark

package main

import (
	"context"
	"fmt"
	"net"
	"slices"
	"sync"
	"testing"

	"github.com/apache/spark-connect-go/v35/spark/client/channel"
	"github.com/apache/spark-connect-go/v35/spark/sparkerrors"
	"github.com/apache/spark-connect-go/v35/spark/sql"
	"github.com/apache/spark-connect-go/v35/spark/sql/types"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// TestSparkChannelMessageSize reads through #sparkChannel an answer larger than
// the 4 MiB gRPC takes by default, as Spark answers the value of a long trip.
func TestSparkChannelMessageSize(t *testing.T) {
	const size = 8 << 20
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer(grpc.MaxSendMsgSize(sparkMaxMessage),
		grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error {
			if err := stream.RecvMsg(&emptypb.Empty{}); err != nil {
				return err
			}
			return stream.SendMsg(wrapperspb.Bytes(make([]byte, size)))
		}))
	go server.Serve(listener)
	defer server.Stop()

	base, err := channel.NewBuilder("sc://" + listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	conn, err := sparkChannel{base}.Build(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	var answer wrapperspb.BytesValue
	if err := conn.Invoke(context.Background(), "/test/Large", &emptypb.Empty{}, &answer); err != nil {
		t.Fatal(err)
	}
	if len(answer.Value) != size {
		t.Errorf("%d bytes read, want %d", len(answer.Value), size)
	}
}

// closingSession is a session that Spark closes: it runs the statements it is given
// until then and refuses each one after, as Spark Connect does.
type closingSession struct {
	sql.SparkSession
	mu     sync.Mutex
	closed bool
	ran    []string
}

type noRows struct{ sql.DataFrame }

func (noRows) Collect(context.Context) ([]types.Row, error) { return nil, nil }

func (s *closingSession) Sql(_ context.Context, q string) (sql.DataFrame, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, sparkerrors.WithType(fmt.Errorf("failed to execute sql: %w",
			&sparkerrors.SparkError{ErrorClass: "INVALID_HANDLE.SESSION_CLOSED"}), sparkerrors.ExecutionError)
	}
	s.ran = append(s.ran, q)
	return noRows{}, nil
}

// TestSparkSessionClosed runs statements side by side after Spark has closed the
// session: one session takes its place, in UTC, and each statement runs once in it.
func TestSparkSessionClosed(t *testing.T) {
	const statements = 8
	ctx := context.Background()
	var opened []*closingSession
	b := &sparkBackend{open: func(context.Context) (sql.SparkSession, error) {
		opened = append(opened, &closingSession{})
		return opened[len(opened)-1], nil
	}}
	if _, err := b.session(ctx, nil); err != nil {
		t.Fatal(err)
	}
	if err := b.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	opened[0].closed = true
	var wg sync.WaitGroup
	for range statements {
		wg.Go(func() {
			if err := b.Ping(ctx); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if len(opened) != 2 {
		t.Fatalf("%d sessions opened, want 2", len(opened))
	}
	want := append([]string{"SET TIME ZONE 'UTC'"}, slices.Repeat([]string{"SELECT 1"}, statements)...)
	if !slices.Equal(opened[1].ran, want) {
		t.Errorf("the next session ran %q, want %q", opened[1].ran, want)
	}
}
