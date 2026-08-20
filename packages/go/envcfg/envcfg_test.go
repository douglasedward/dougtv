package envcfg

import (
	"testing"
	"time"
)

func TestIntOr(t *testing.T) {
	t.Run("returns the fallback when unset", func(t *testing.T) {
		got, err := IntOr("DOUGTV_TEST_UNSET_INT", 42)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got != 42 {
			t.Fatalf("got %d, want 42", got)
		}
	})

	t.Run("parses a set value", func(t *testing.T) {
		t.Setenv("DOUGTV_TEST_INT", "7")
		got, err := IntOr("DOUGTV_TEST_INT", 42)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got != 7 {
			t.Fatalf("got %d, want 7", got)
		}
	})

	t.Run("errors on a non-integer", func(t *testing.T) {
		t.Setenv("DOUGTV_TEST_INT", "seven")
		if _, err := IntOr("DOUGTV_TEST_INT", 42); err == nil {
			t.Fatal("expected an error, got nil")
		}
	})
}

func TestDurationOr(t *testing.T) {
	t.Run("returns the fallback when unset", func(t *testing.T) {
		got, err := DurationOr("DOUGTV_TEST_UNSET_DUR", 5*time.Second)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got != 5*time.Second {
			t.Fatalf("got %s, want 5s", got)
		}
	})

	t.Run("errors on a bare number", func(t *testing.T) {
		t.Setenv("DOUGTV_TEST_DUR", "30")
		if _, err := DurationOr("DOUGTV_TEST_DUR", time.Second); err == nil {
			t.Fatal("expected an error for a unitless duration, got nil")
		}
	})
}

func TestStringOr(t *testing.T) {
	t.Setenv("DOUGTV_TEST_STR", "")
	if got := StringOr("DOUGTV_TEST_STR", "fallback"); got != "fallback" {
		t.Fatalf("got %q, want %q — empty must be treated as unset", got, "fallback")
	}
}
