package telemetry

import "testing"

func TestFromEnv(t *testing.T) {
	tests := []struct {
		name string
		env  map[string]string
		want Config
	}{
		{
			name: "defaults when nothing is set",
			env:  map[string]string{},
			want: Config{
				ServiceName:    "ws-gateway",
				ServiceVersion: "dev",
				Environment:    "local",
				OTLPEndpoint:   "",
				SampleRatio:    1.0,
			},
		},
		{
			name: "environment overrides every field",
			env: map[string]string{
				"SERVICE_VERSION":             "1.2.3",
				"ENVIRONMENT":                 "prod",
				"OTEL_EXPORTER_OTLP_ENDPOINT": "otel-collector:4317",
				"OTEL_TRACES_SAMPLER_ARG":     "0.25",
			},
			want: Config{
				ServiceName:    "ws-gateway",
				ServiceVersion: "1.2.3",
				Environment:    "prod",
				OTLPEndpoint:   "otel-collector:4317",
				SampleRatio:    0.25,
			},
		},
		{
			name: "unparseable sample ratio falls back to 1.0",
			env:  map[string]string{"OTEL_TRACES_SAMPLER_ARG": "banana"},
			want: Config{
				ServiceName:    "ws-gateway",
				ServiceVersion: "dev",
				Environment:    "local",
				SampleRatio:    1.0,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for k, v := range tt.env {
				t.Setenv(k, v)
			}
			got := FromEnv("ws-gateway")
			if got != tt.want {
				t.Errorf("FromEnv() = %+v, want %+v", got, tt.want)
			}
		})
	}
}

func TestConfigValidate(t *testing.T) {
	tests := []struct {
		name    string
		cfg     Config
		wantErr bool
	}{
		{"valid", Config{ServiceName: "x", SampleRatio: 0.5}, false},
		{"empty service name", Config{ServiceName: "", SampleRatio: 1}, true},
		{"ratio below zero", Config{ServiceName: "x", SampleRatio: -0.1}, true},
		{"ratio above one", Config{ServiceName: "x", SampleRatio: 1.1}, true},
		{"ratio at bounds", Config{ServiceName: "x", SampleRatio: 1.0}, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.cfg.Validate()
			if (err != nil) != tt.wantErr {
				t.Errorf("Validate() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}
