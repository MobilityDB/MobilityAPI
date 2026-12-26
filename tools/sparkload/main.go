//go:build spark

// Command sparkload runs a SQL file through Spark Connect, one statement per
// line, so a fixture loads into the Spark the tier reads with the client the tier
// itself uses: the session is built as #openSpark builds it and each statement
// runs as the tier's #Exec runs one, Sql then Collect. Those live in the tier's
// main package, which a command cannot import. A line that is empty or starts with
// -- is skipped; a statement that fails stops the load with its line number and
// Spark's error.
//
//	go run -tags spark ./tools/sparkload <host:port> <file.sql>
package main

import (
	"bufio"
	"context"
	"fmt"
	"os"
	"strings"

	"github.com/apache/spark-connect-go/v35/spark/sql"
)

func main() {
	if len(os.Args) != 3 {
		fmt.Fprintln(os.Stderr, "usage: sparkload <host:port> <file.sql>")
		os.Exit(2)
	}
	if err := load(os.Args[1], os.Args[2]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func load(addr, path string) error {
	ctx := context.Background()
	s, err := sql.NewSessionBuilder().Remote("sc://" + addr).Build(ctx)
	if err != nil {
		return err
	}
	defer s.Stop()
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	n, ran := 0, 0
	for sc.Scan() {
		n++
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "--") {
			continue
		}
		df, err := s.Sql(ctx, line)
		if err == nil {
			_, err = df.Collect(ctx)
		}
		if err != nil {
			return fmt.Errorf("%s:%d: %w", path, n, err)
		}
		ran++
	}
	if err := sc.Err(); err != nil {
		return err
	}
	fmt.Printf("%s: %d statements\n", path, ran)
	return nil
}
