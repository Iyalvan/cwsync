package main

import (
	"bytes"
	"encoding/json"
	"log"
	"os"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/cloudwatchlogs"
)

func TestEmitEventKeepsMultiLineRecordOnOneLine(t *testing.T) {
	original := EventLogger
	t.Cleanup(func() { EventLogger = original })
	var out bytes.Buffer
	EventLogger = log.New(&out, "", 0)

	want := logEvent{
		Service:       "postgres",
		LogGroup:      "/aws/rds/instance/acme/postgresql",
		Stream:        "acme-1",
		Timestamp:     1730000000000,
		Seq:           2,
		IngestionTime: 1730000001000,
		Message:       "LOG:  statement: select 1\n\tfrom <acme> & more",
	}
	emitEvent(want.Service, want.LogGroup, want.Stream, want.Seq, &cloudwatchlogs.OutputLogEvent{
		Timestamp:     aws.Int64(want.Timestamp),
		IngestionTime: aws.Int64(want.IngestionTime),
		Message:       aws.String(want.Message),
	})

	if strings.Count(out.String(), "\n") != 1 {
		t.Fatalf("want exactly one line, got %q", out.String())
	}
	var got logEvent
	if err := json.Unmarshal(out.Bytes(), &got); err != nil {
		t.Fatalf("line is not json: %v", err)
	}
	if got != want {
		t.Errorf("got %+v, want %+v", got, want)
	}
}

func TestDiagnosticsStayOffStdout(t *testing.T) {
	if InfoLogger.Writer() != os.Stderr {
		t.Error("InfoLogger must write to stderr so stdout carries only events")
	}
}
