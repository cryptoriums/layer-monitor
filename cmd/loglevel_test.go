package main

import (
	"bytes"
	"strings"
	"testing"

	"github.com/rs/zerolog"

	"cosmossdk.io/log"
)

func TestLogLevelFromEnv(t *testing.T) {
	cases := map[string]zerolog.Level{
		"":        zerolog.InfoLevel,
		"debug":   zerolog.DebugLevel,
		"DEBUG":   zerolog.DebugLevel,
		" warn ":  zerolog.WarnLevel,
		"error":   zerolog.ErrorLevel,
		"verbose": zerolog.InfoLevel,
	}
	for in, want := range cases {
		t.Setenv("LOG_LEVEL", in)
		if got := logLevelFromEnv(); got != want {
			t.Errorf("LOG_LEVEL=%q: got %v, want %v", in, got, want)
		}
	}
}

func TestDefaultLevelDropsDebug(t *testing.T) {
	t.Setenv("LOG_LEVEL", "")
	var buf bytes.Buffer
	logger := log.NewLogger(&buf, log.LevelOption(logLevelFromEnv()), log.ColorOption(false))
	logger.Debug("debug line")
	logger.Info("info line")
	out := buf.String()
	if strings.Contains(out, "debug line") || !strings.Contains(out, "info line") {
		t.Fatalf("unexpected output: %q", out)
	}
}
