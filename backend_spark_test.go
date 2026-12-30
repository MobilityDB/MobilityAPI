//go:build spark

package main

import (
	"context"
	"net"
	"testing"

	"github.com/apache/spark-connect-go/v35/spark/client/channel"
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
