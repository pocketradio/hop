package runctx

import (
	"context"
	"testing"
)

func TestRunIDDefaultsAndOverrides(t *testing.T) {
	if got := ID(context.Background()); got != LegacyID {
		t.Fatalf("got %q, want %q", got, LegacyID)
	}
	if got := ID(WithID(context.Background(), "run-a")); got != "run-a" {
		t.Fatalf("got %q, want run-a", got)
	}
}
