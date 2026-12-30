//go:build bridgejob

// The bridge jobs of tutorial-stream answer the values and the watermarks of the
// in-process engine, and the positions of the service. The jobs need the runtimes their READMEs state, so the test is
// built under its own tag, and skips a runtime whose command is not set:
//
//	MFAPI_FLINK_CMD=... MFAPI_KAFKA_CMD=... MFAPI_NEBULA_CMD=... go test -tags bridgejob -run TestBridgeJobAnswers .
package main

import (
	"os"
	"strings"
	"testing"
)

func TestBridgeJobAnswers(t *testing.T) {
	for name, job := range map[string]func() (StreamEngine, error){"flink": newFlinkEngine, "kafka": newKafkaEngine, "nebula": newNebulaEngine} {
		t.Run(name, func(t *testing.T) {
			if cmd := "MFAPI_" + strings.ToUpper(name) + "_CMD"; os.Getenv(cmd) == "" {
				t.Skip(cmd + " is not set")
			}
			e, err := job()
			if err != nil {
				t.Fatal(err)
			}
			checkWatermarks(t, e)
			checkPositions(t, e.(*bridgeEngine))
		})
	}
}
