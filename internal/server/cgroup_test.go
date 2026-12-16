//go:build linux

package server

import (
	"errors"
	"math"
	"os"
	"path/filepath"
	"testing"
)

func TestCgroup_ReadMemoryMax(t *testing.T) {
	t.Parallel()

	tmpDir := t.TempDir()

	validFile := filepath.Join(tmpDir, "memory_valid.max")
	if err := os.WriteFile(validFile, []byte("1073741824\n"), 0o600); err != nil {
		t.Fatalf("WriteFile failed: %v", err)
	}

	maxFile := filepath.Join(tmpDir, "memory_max.max")
	if err := os.WriteFile(maxFile, []byte("max\n"), 0o600); err != nil {
		t.Fatalf("WriteFile failed: %v", err)
	}

	invFile := filepath.Join(tmpDir, "inv.max")
	if err := os.WriteFile(invFile, []byte("not_a_number\n"), 0o600); err != nil {
		t.Fatalf("WriteFile failed: %v", err)
	}

	negFile := filepath.Join(tmpDir, "neg.max")
	if err := os.WriteFile(negFile, []byte("-100\n"), 0o600); err != nil {
		t.Fatalf("WriteFile failed: %v", err)
	}

	zeroFile := filepath.Join(tmpDir, "zero.max")
	if err := os.WriteFile(zeroFile, []byte("0\n"), 0o600); err != nil {
		t.Fatalf("WriteFile failed: %v", err)
	}

	tests := [...]struct {
		errAssert func(t *testing.T, err error)
		name      string
		path      string
		wantLimit int64
	}{
		{
			name:      "valid numeric limit",
			path:      validFile,
			wantLimit: 1073741824,
			errAssert: func(t *testing.T, err error) {
				if err != nil {
					t.Fatalf("Expected nil error, got: %v", err)
				}
			},
		},
		{
			name: "max unlimited limit",
			path: maxFile,
			errAssert: func(t *testing.T, err error) {
				if !errors.Is(err, ErrMemoryUnlimited) {
					t.Fatalf("Expected ErrMemoryUnlimited, got: %v", err)
				}
			},
		},
		{
			name: "non-existent file",
			path: filepath.Join(tmpDir, "non_existent"),
			errAssert: func(t *testing.T, err error) {
				if err == nil {
					t.Fatal("Expected error for non-existent file, got nil")
				}
			},
		},
		{
			name: "invalid non-numeric format",
			path: invFile,
			errAssert: func(t *testing.T, err error) {
				if err == nil {
					t.Fatal("Expected error for non-number limit, got nil")
				}
			},
		},
		{
			name: "negative number format",
			path: negFile,
			errAssert: func(t *testing.T, err error) {
				if err == nil {
					t.Fatal("Expected error for negative limit, got nil")
				}
			},
		},
		{
			name: "zero number format",
			path: zeroFile,
			errAssert: func(t *testing.T, err error) {
				if err == nil {
					t.Fatal("Expected error for zero limit, got nil")
				}
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			limit, err := ReadMemoryMax(tc.path)
			tc.errAssert(t, err)
			if tc.wantLimit > 0 && limit != tc.wantLimit {
				t.Fatalf("Expected limit %d, got %d", tc.wantLimit, limit)
			}
		})
	}
}

func TestCgroup_CalibrateMemoryLimitFrom(t *testing.T) {
	tmpDir := t.TempDir()
	cgroupFile := filepath.Join(tmpDir, "memory.max")
	if err := os.WriteFile(cgroupFile, []byte("1000000000\n"), 0o600); err != nil {
		t.Fatalf("WriteFile failed: %v", err)
	}

	maxFile := filepath.Join(tmpDir, "max.max")
	if err := os.WriteFile(maxFile, []byte("max\n"), 0o600); err != nil {
		t.Fatalf("WriteFile failed: %v", err)
	}

	invFile := filepath.Join(tmpDir, "invalid.max")
	if err := os.WriteFile(invFile, []byte("bad\n"), 0o600); err != nil {
		t.Fatalf("WriteFile failed: %v", err)
	}

	tests := [...]struct {
		setupEnv    func()
		assertLimit func(t *testing.T, limit int64, err error)
		name        string
		path        string
		ratio       float64
	}{
		{
			name:     "calibrated limit with 0.85 ratio",
			setupEnv: func() { t.Setenv("GOMEMLIMIT", "") },
			path:     cgroupFile,
			ratio:    0.85,
			assertLimit: func(t *testing.T, limit int64, err error) {
				if err != nil {
					t.Fatalf("CalibrateMemoryLimitFrom failed: %v", err)
				}
				if limit != 850000000 {
					t.Fatalf("Expected calibrated limit 850000000, got %d", limit)
				}
			},
		},
		{
			name:     "calibrated limit with 0.50 ratio",
			setupEnv: func() { t.Setenv("GOMEMLIMIT", "") },
			path:     cgroupFile,
			ratio:    0.50,
			assertLimit: func(t *testing.T, limit int64, err error) {
				if err != nil {
					t.Fatalf("CalibrateMemoryLimitFrom failed: %v", err)
				}
				if limit != 500000000 {
					t.Fatalf("Expected calibrated limit 500000000, got %d", limit)
				}
			},
		},
		{
			name:     "explicit GOMEMLIMIT overrides cgroup",
			setupEnv: func() { t.Setenv("GOMEMLIMIT", "500MiB") },
			path:     cgroupFile,
			ratio:    0.85,
			assertLimit: func(t *testing.T, limit int64, err error) {
				if err != nil {
					t.Fatalf("CalibrateMemoryLimitFrom with env failed: %v", err)
				}
				if limit <= 0 {
					t.Fatalf("Expected positive current limit, got %d", limit)
				}
			},
		},
		{
			name:     "negative ratio falls back to default 0.85",
			setupEnv: func() { t.Setenv("GOMEMLIMIT", "") },
			path:     cgroupFile,
			ratio:    -0.1,
			assertLimit: func(t *testing.T, limit int64, err error) {
				if err != nil || limit != 850000000 {
					t.Fatalf("Expected fallback to 0.85 limit 850000000, got limit %d, err %v", limit, err)
				}
			},
		},
		{
			name:     "NaN ratio falls back to default 0.85",
			setupEnv: func() { t.Setenv("GOMEMLIMIT", "") },
			path:     cgroupFile,
			ratio:    math.NaN(),
			assertLimit: func(t *testing.T, limit int64, err error) {
				if err != nil || limit != 850000000 {
					t.Fatalf("Expected fallback to 0.85 limit 850000000, got limit %d, err %v", limit, err)
				}
			},
		},
		{
			name:     "ratio >= 1.0 falls back to default 0.85",
			setupEnv: func() { t.Setenv("GOMEMLIMIT", "") },
			path:     cgroupFile,
			ratio:    1.0,
			assertLimit: func(t *testing.T, limit int64, err error) {
				if err != nil || limit != 850000000 {
					t.Fatalf("Expected fallback to 0.85 limit 850000000, got limit %d, err %v", limit, err)
				}
			},
		},
		{
			name:     "non-existent cgroup path falls back cleanly",
			setupEnv: func() { t.Setenv("GOMEMLIMIT", "") },
			path:     filepath.Join(tmpDir, "non_existent"),
			ratio:    0.85,
			assertLimit: func(t *testing.T, limit int64, err error) {
				if err != nil {
					t.Fatalf("Expected nil error for non-existent cgroup path, got: %v", err)
				}
				if limit <= 0 {
					t.Fatalf("Expected positive current limit, got %d", limit)
				}
			},
		},
		{
			name:     "max unlimited cgroup falls back cleanly",
			setupEnv: func() { t.Setenv("GOMEMLIMIT", "") },
			path:     maxFile,
			ratio:    0.85,
			assertLimit: func(t *testing.T, limit int64, err error) {
				if err != nil {
					t.Fatalf("Expected nil error for max cgroup limit, got %v", err)
				}
				if limit <= 0 {
					t.Fatalf("Expected positive current limit, got %d", limit)
				}
			},
		},
		{
			name:     "corrupt cgroup content returns error",
			setupEnv: func() { t.Setenv("GOMEMLIMIT", "") },
			path:     invFile,
			ratio:    0.85,
			assertLimit: func(t *testing.T, _ int64, err error) {
				if err == nil {
					t.Fatal("Expected error for invalid cgroup content, got nil")
				}
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			tc.setupEnv()
			target, err := CalibrateMemoryLimitFrom(tc.path, tc.ratio)
			tc.assertLimit(t, target, err)
		})
	}
}
