package logging

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"
)

func TestConfigureLevels(t *testing.T) {
	t.Cleanup(func() { slog.SetDefault(slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil))) })

	cases := []struct {
		name      string
		level     string
		wantDebug bool
		wantInfo  bool
	}{
		{name: "debug", level: "debug", wantDebug: true, wantInfo: true},
		{name: "info", level: "info", wantDebug: false, wantInfo: true},
		{name: "warn", level: "WARN", wantDebug: false, wantInfo: false},
		{name: "error", level: "error", wantDebug: false, wantInfo: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var out bytes.Buffer
			if err := Configure(&out, tc.level); err != nil {
				t.Fatalf("Configure(%q): %v", tc.level, err)
			}
			slog.Debug("debug-line")
			slog.Info("info-line")
			got := out.String()
			if strings.Contains(got, "debug-line") != tc.wantDebug {
				t.Fatalf("level %q: debug output = %q, wantDebug=%v", tc.level, got, tc.wantDebug)
			}
			if strings.Contains(got, "info-line") != tc.wantInfo {
				t.Fatalf("level %q: info output = %q, wantInfo=%v", tc.level, got, tc.wantInfo)
			}
		})
	}
	if err := Configure(&bytes.Buffer{}, "verbose"); err == nil {
		t.Fatal("Configure accepted invalid level")
	}
}
