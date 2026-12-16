package testutil

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"go.uber.org/goleak"
	"golang.org/x/sys/unix"

	"github.com/flexer2006/lateledger/internal/domain"
	"github.com/flexer2006/lateledger/internal/telemetry"
)

const (
	loopbackProbeTimeout   = 500 * time.Millisecond
	loopbackDialTimeout    = 200 * time.Millisecond
	synthLockFileName      = "lateledger_unit_flock_probe.lock"
	synthConcurrentWorkers = 16
	simulatedTestFailCode  = 2
	w3cTraceVersion        = "00"
	w3cTraceFlagsSampled   = "01"
	w3cTraceIDLen          = 32
	w3cSpanIDLen           = 16
	uuidVersionNibbleMask  = 0xf0
	uuidVersionFourNibble  = 0x40
	uuidVariantTwoBitMask  = 0xc0
	uuidVariantRFC4122Bits = 0x80
	uuidVersionByteIndex   = 6
	uuidVariantByteIndex   = 8
)

func TestTestutil_GoleakOptions(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		name      string
		extra     []goleak.Option
		wantDelta int
	}{
		{
			name:      "default_options",
			extra:     nil,
			wantDelta: 0,
		},
		{
			name:      "with_extra_option",
			extra:     []goleak.Option{goleak.IgnoreCurrent()},
			wantDelta: 1,
		},
	}

	baseLen := len(GoleakOptions())
	if baseLen == 0 {
		t.Fatal("expected non-empty default goleak options")
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			opts := GoleakOptions(tc.extra...)
			if len(opts) != baseLen+tc.wantDelta {
				t.Fatalf("got %d options, want %d", len(opts), baseLen+tc.wantDelta)
			}
		})
	}
}

func TestTestutil_RunTestMainPreservesNonZeroExitCode(t *testing.T) {
	t.Parallel()

	var cleanedUp atomic.Bool
	code := runTestMainWithCleanup(
		func() int { return simulatedTestFailCode },
		func() { cleanedUp.Store(true) },
	)
	if code != simulatedTestFailCode {
		t.Fatalf("expected non-zero test exit code %d to be preserved, got %d", simulatedTestFailCode, code)
	}
	if !cleanedUp.Load() {
		t.Fatal("expected cleanup callback to execute before returning non-zero exit code")
	}
}

func TestTestutil_AcquireFileLockSerializesAcrossDescriptors(t *testing.T) {
	t.Parallel()

	release, err := acquireFileLock(synthLockFileName)
	if err != nil {
		t.Fatalf("acquireFileLock failed: %v", err)
	}
	defer release()

	tempRoot, err := os.OpenRoot(os.TempDir())
	if err != nil {
		t.Fatalf("open temp root: %v", err)
	}
	defer func() { _ = tempRoot.Close() }()

	probeFile, err := tempRoot.OpenFile(synthLockFileName, os.O_CREATE|os.O_RDWR, integrationLockFilePerm)
	if err != nil {
		t.Fatalf("open probe lock file: %v", err)
	}
	defer func() { _ = probeFile.Close() }()

	rawConn, err := probeFile.SyscallConn()
	if err != nil {
		t.Fatalf("probe SyscallConn: %v", err)
	}

	probeErr := flockRawConn(rawConn, unix.LOCK_EX|unix.LOCK_NB)
	if !errors.Is(probeErr, unix.EWOULDBLOCK) && !errors.Is(probeErr, unix.EAGAIN) {
		t.Fatalf("expected EWOULDBLOCK/EAGAIN while lock is held, got %v", probeErr)
	}

	release()

	if flockErr := flockRawConn(rawConn, unix.LOCK_EX|unix.LOCK_NB); flockErr != nil {
		t.Fatalf("expected lock acquisition after release to succeed, got %v", flockErr)
	}
	_ = flockRawConn(rawConn, unix.LOCK_UN)
}

func TestTestutil_SyntheticIDAndTraceDeterminism(t *testing.T) {
	t.Parallel()

	id1 := NextSyntheticID("evt-synth")
	id2 := NextSyntheticID("evt-synth")
	if id1 == id2 {
		t.Fatalf("expected distinct monotonic synthetic IDs, got duplicate %q", id1)
	}

	tp := GenerateTraceParent()
	version, traceID, spanID, flags, err := telemetry.ParseTraceParent(tp)
	if err != nil {
		t.Fatalf("GenerateTraceParent produced invalid W3C header %q: %v", tp, err)
	}
	if version != w3cTraceVersion || len(traceID) != w3cTraceIDLen || len(spanID) != w3cSpanIDLen || flags != w3cTraceFlagsSampled {
		t.Fatalf("unexpected parsed traceparent segments: v=%s trace=%s span=%s flags=%s", version, traceID, spanID, flags)
	}

	var ran atomic.Int32
	RunConcurrent(synthConcurrentWorkers, func(_ int) {
		ran.Add(1)
	})
	if got := ran.Load(); got != synthConcurrentWorkers {
		t.Fatalf("RunConcurrent executed %d workers, want %d", got, synthConcurrentWorkers)
	}
}

func TestTestutil_ModuleRootAndConfigResolvers(t *testing.T) {
	t.Parallel()

	root := ModuleRoot(t)
	if _, err := os.Stat(filepath.Join(root, goModFileName)); err != nil {
		t.Fatalf("expected %s in module root %q: %v", goModFileName, root, err)
	}

	for _, resolver := range [...]struct {
		fn   func() string
		name string
	}{
		{name: "ResolvePostgresURL", fn: ResolvePostgresURL},
		{name: "ResolveAppPostgresURL", fn: ResolveAppPostgresURL},
		{name: "ResolveRedisAddr", fn: ResolveRedisAddr},
		{name: "ResolveKafkaBrokers", fn: ResolveKafkaBrokers},
	} {
		if got := resolver.fn(); got == "" {
			t.Fatalf("expected non-empty %s()", resolver.name)
		}
	}
}

func TestTestutil_ClosedLoopbackAddr(t *testing.T) {
	t.Parallel()

	addr := ClosedLoopbackAddr(t)
	if addr == "" {
		t.Fatal("expected non-empty loopback address")
	}

	ctx, cancel := context.WithTimeout(t.Context(), loopbackProbeTimeout)
	defer cancel()

	conn, err := new(net.Dialer{Timeout: loopbackDialTimeout}).DialContext(ctx, networkTCP, addr)
	if err == nil {
		_ = conn.Close()
		t.Fatalf("expected closed loopback address %s to refuse connections", addr)
	}
}

func TestTestutil_ParseOrDeriveTenantUUID(t *testing.T) {
	t.Parallel()

	explicitUUID := uuid.MustParse("11111111-2222-4333-8444-555555555555")
	if got := ParseOrDeriveTenantUUID(explicitUUID.String()); got != explicitUUID {
		t.Fatalf("expected explicit UUID %s passthrough, got %s", explicitUUID, got)
	}

	d1 := ParseOrDeriveTenantUUID("tenant-synth-deterministic-a")
	d2 := ParseOrDeriveTenantUUID("tenant-synth-deterministic-a")
	d3 := ParseOrDeriveTenantUUID("tenant-synth-deterministic-b")
	wantDomain := domain.DeriveDeterministicUUIDv4(tenantUUIDSeedPrefix + "tenant-synth-deterministic-a")

	if d1 != d2 || d1 != wantDomain || d1 == d3 || d1 == uuid.Nil() {
		t.Fatalf("deterministic derivation mismatch: d1=%s d2=%s d3=%s domain=%s", d1, d2, d3, wantDomain)
	}
	if d1[uuidVersionByteIndex]&uuidVersionNibbleMask != uuidVersionFourNibble {
		t.Fatalf("expected UUIDv4 version nibble, got %x", d1[uuidVersionByteIndex])
	}
	if d1[uuidVariantByteIndex]&uuidVariantTwoBitMask != uuidVariantRFC4122Bits {
		t.Fatalf("expected RFC4122 variant bits, got %x", d1[uuidVariantByteIndex])
	}
}
