//go:build bridgejob

// The bridge jobs of tutorial-stream answer the values and the watermarks of the
// in-process engine. The jobs need a Java runtime and the class path their READMEs
// state, so the test is built under its own tag:
//
//	MFAPI_FLINK_CMD=... MFAPI_KAFKA_CMD=... go test -tags bridgejob -run TestBridgeJobWatermark .
package main

import "testing"

func TestBridgeJobWatermark(t *testing.T) {
	for name, job := range map[string]func() (StreamEngine, error){"flink": newFlinkEngine, "kafka": newKafkaEngine} {
		t.Run(name, func(t *testing.T) {
			e, err := job()
			if err != nil {
				t.Fatal(err)
			}
			checkWatermarks(t, e)
		})
	}
}
