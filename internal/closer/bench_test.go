package closer

import (
	"context"
	"testing"
	"time"
	"uuid"

	"go.uber.org/zap"

	"github.com/flexer2006/lateledger/internal/domain"
)

type benchCloserRepo struct {
	expired, closing []*domain.BillingWindow
	snapshots        []*domain.WindowSnapshot
}

func (r *benchCloserRepo) GetExpiredOpenWindows(_ context.Context, _ time.Time) ([]*domain.BillingWindow, error) {
	return r.expired, nil
}

func (r *benchCloserRepo) TransitionToClosing(_ context.Context, _ uuid.UUID, _ string) error {
	return nil
}

func (r *benchCloserRepo) GetClosingWindows(_ context.Context, _ time.Time) ([]*domain.BillingWindow, error) {
	return r.closing, nil
}

func (r *benchCloserRepo) CloseWindowSerializable(_ context.Context, _ uuid.UUID, _ string) ([]*domain.WindowSnapshot, error) {
	return r.snapshots, nil
}

const (
	benchWindowExpiredID = "win-synth-bench-expired"
	benchWindowClosingID = "win-synth-bench-closing"
	benchAccountID       = "acct-synth-bench"
	benchMeterID         = "meter-synth-01"
	benchChecksumHex     = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	benchCloserActor     = "closer_daemon"
	benchTotalAmount     = int64(1000)
	benchEventCount      = int64(10)
)

func BenchmarkDaemon_ProcessCycle_Unit(b *testing.B) {
	tenantID := uuid.New()
	startTime := time.Date(2026, 11, 14, 10, 0, 0, 0, time.UTC)
	endTime := startTime.Add(time.Hour)
	watermarkTime := endTime.Add(DefaultGracePeriod)
	evalTime := watermarkTime.Add(time.Minute)

	repo := new(benchCloserRepo{
		expired: []*domain.BillingWindow{
			{
				TenantID:      tenantID,
				WindowID:      benchWindowExpiredID,
				MeterID:       benchMeterID,
				StartTime:     startTime,
				EndTime:       endTime,
				WatermarkTime: watermarkTime,
				Status:        domain.WindowStateOpen,
			},
		},
		closing: []*domain.BillingWindow{
			{
				TenantID:      tenantID,
				WindowID:      benchWindowClosingID,
				MeterID:       benchMeterID,
				StartTime:     startTime,
				EndTime:       endTime,
				WatermarkTime: watermarkTime,
				Status:        domain.WindowStatePendingClose,
			},
		},
		snapshots: []*domain.WindowSnapshot{
			{
				SnapshotID:      uuid.New(),
				TenantID:        tenantID,
				WindowID:        benchWindowClosingID,
				AccountID:       benchAccountID,
				MeterID:         benchMeterID,
				TotalAmount:     benchTotalAmount,
				EventCount:      benchEventCount,
				PayloadChecksum: benchChecksumHex,
				ClosedAt:        evalTime,
				ClosedBy:        benchCloserActor,
				CreatedAt:       evalTime,
			},
		},
	})

	daemon, err := NewDaemon(DefaultConfig(), repo, ZeroLagChecker{}, zap.NewNop())
	if err != nil {
		b.Fatalf("NewDaemon failed: %v", err)
	}

	ctx := b.Context()
	b.ReportAllocs()
	for b.Loop() {
		snaps, evalErr := daemon.EvaluateAndCloseWindows(ctx, evalTime)
		if evalErr != nil || len(snaps) != 1 {
			b.Fatalf("unexpected EvaluateAndCloseWindows result: snaps=%d, err=%v", len(snaps), evalErr)
		}
	}
}
