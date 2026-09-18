package config

import (
	"strings"
	"testing"
	"time"
)

func TestLoadDefaults(t *testing.T) {
	cfg, err := Load()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if cfg.HTTPPort != 8080 {
		t.Errorf("HTTPPort = %d, want 8080", cfg.HTTPPort)
	}
	if cfg.RTMPPort != 1935 {
		t.Errorf("RTMPPort = %d, want 1935", cfg.RTMPPort)
	}
	if cfg.ControlTimeout != 200*time.Millisecond {
		t.Errorf("ControlTimeout = %s, want 200ms — this is the spec's budget", cfg.ControlTimeout)
	}
	if cfg.PipelineBufferFrames <= 0 {
		t.Errorf("PipelineBufferFrames = %d, want a positive capacity", cfg.PipelineBufferFrames)
	}
	if cfg.IngestNode == "" {
		t.Error("IngestNode is empty, want the hostname as a fallback")
	}
}

func TestLoadRejectsBadValues(t *testing.T) {
	tests := []struct {
		name    string
		env     map[string]string
		wantErr string
	}{
		{
			name:    "drain delay at or above shutdown timeout",
			env:     map[string]string{"DRAIN_DELAY": "30s", "SHUTDOWN_TIMEOUT": "30s"},
			wantErr: "DRAIN_DELAY",
		},
		{
			name:    "rtmp port out of range",
			env:     map[string]string{"RTMP_PORT": "70000"},
			wantErr: "RTMP_PORT",
		},
		{
			name:    "http and rtmp on the same port",
			env:     map[string]string{"PORT": "1935"},
			wantErr: "must differ",
		},
		{
			name:    "zero pipeline buffer",
			env:     map[string]string{"PIPELINE_BUFFER_FRAMES": "0"},
			wantErr: "PIPELINE_BUFFER_FRAMES",
		},
		{
			name:    "unbounded control timeout",
			env:     map[string]string{"CONTROL_TIMEOUT": "0s"},
			wantErr: "CONTROL_TIMEOUT",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for k, v := range tt.env {
				t.Setenv(k, v)
			}
			_, err := Load()
			if err == nil {
				t.Fatal("expected an error, got nil")
			}
			if !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("error %q does not mention %q", err, tt.wantErr)
			}
		})
	}
}

func TestTranscoderDefaults(t *testing.T) {
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.TranscoderAddr != "localhost:50052" {
		t.Errorf("TranscoderAddr = %q, want localhost:50052", cfg.TranscoderAddr)
	}
	if cfg.TranscoderRetryWindow != 2*time.Second {
		t.Errorf("TranscoderRetryWindow = %s, want 2s", cfg.TranscoderRetryWindow)
	}
}

func TestTranscoderRetryWindowMustBePositive(t *testing.T) {
	t.Setenv("TRANSCODER_RETRY_WINDOW", "0s")
	// An unbounded — or instantaneous — retry is not a declared
	// failure direction, and this hop is required to have one.
	if _, err := Load(); err == nil {
		t.Fatal("Load() accepted a non-positive TRANSCODER_RETRY_WINDOW")
	}
}
