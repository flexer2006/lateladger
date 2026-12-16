//go:build integration

package invariants

import (
	"fmt"
	"slices"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/flexer2006/lateledger/internal/domain"
	"github.com/flexer2006/lateledger/tests/testutil"
)

const (
	inv10QuotaOneMillion   = testutil.MicroUnit(1_000_000)
	inv10QuotaHalfMillion  = testutil.MicroUnit(500_000)
	inv10QuotaFiveMillion  = testutil.MicroUnit(5_000_000)
	inv10TenantAUnits      = testutil.MicroUnit(600_000)
	inv10TenantBUnits      = testutil.MicroUnit(500_000)
	inv10IdemTenant1Units  = testutil.MicroUnit(100_000)
	inv10IdemTenant2Units  = testutil.MicroUnit(200_000)
	inv10StressUnitsPerReq = testutil.MicroUnit(5_000)
	inv10StressReqsPerTen  = 20
	inv10StressTenantCount = 4
)

func TestInvariant_INV10_FailClosedRLSWhenTenantUnset(t *testing.T) {
	h := testutil.NewTestHarness(t)
	ctx := t.Context()

	fxA := testutil.SeedAccount(t, h, testutil.SeedOpts{
		TenantID:   "tenant-synth-inv10-rls-01",
		AccountID:  "acct-synth-inv10-rls-01",
		MeterID:    "meter-synth-inv10-rls-01",
		QuotaLimit: inv10QuotaOneMillion,
	})
	fxB := testutil.SeedAccount(t, h, testutil.SeedOpts{
		TenantID:   "tenant-synth-inv10-rls-02",
		AccountID:  "acct-synth-inv10-rls-02",
		MeterID:    "meter-synth-inv10-rls-02",
		QuotaLimit: inv10QuotaOneMillion,
	})
	if recErr := h.Repo.RecordUsageEvent(ctx, nil, new(domain.UsageEvent{
		EventID:        "evt-synth-inv10-rls-a",
		TenantID:       fxA.TenantUUID,
		AccountID:      fxA.AccountID,
		MeterID:        fxA.MeterID,
		Amount:         int64(inv10IdemTenant1Units),
		IdempotencyKey: "idem-synth-inv10-rls-a",
		EventTime:      testutil.SynthEpoch,
		ArrivalTime:    testutil.SynthEpoch,
		Status:         domain.UsageEventStatusAccepted,
		CreatedAt:      testutil.SynthEpoch,
	})); recErr != nil {
		t.Fatalf("[%s] RecordUsageEvent failed: %v", testutil.ErrCodeInv10TenantCrossLeak, recErr)
	}

	cases := [...]struct {
		name, tenantVal string
		setTenant       bool
		wantCount       int
	}{
		{
			name:      "unset_tenant_fails_closed",
			setTenant: false,
			wantCount: 0,
		},
		{
			name:      "empty_tenant_fails_closed",
			tenantVal: "",
			setTenant: true,
			wantCount: 0,
		},
		{
			name:      "other_tenant_denied_cross_tenant_row",
			tenantVal: fxB.TenantUUID.String(),
			setTenant: true,
			wantCount: 0,
		},
		{
			name:      "matching_tenant_allowed_own_row",
			tenantVal: fxA.TenantUUID.String(),
			setTenant: true,
			wantCount: 1,
		},
	}

	testutil.WithAppRole(ctx, t, h.DBPool, func(conn *pgxpool.Conn) {
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				tx, txErr := conn.Begin(ctx)
				if txErr != nil {
					t.Fatalf("[%s] begin tx failed: %v", testutil.ErrCodeInv10TenantCrossLeak, txErr)
				}
				defer func() { _ = tx.Rollback(ctx) }()

				if tc.setTenant {
					if _, setErr := tx.Exec(ctx, testutil.SetTenantConfigSQL, tc.tenantVal, true); setErr != nil {
						t.Fatalf("[%s] set_config failed: %v", testutil.ErrCodeInv10TenantCrossLeak, setErr)
					}
				}

				var gotCount int
				if qErr := tx.QueryRow(ctx, testutil.CountUsageEventsAllSQL).Scan(&gotCount); qErr != nil {
					t.Fatalf("[%s] query usage_events under RLS failed: %v", testutil.ErrCodeInv10TenantCrossLeak, qErr)
				}
				if gotCount != tc.wantCount {
					t.Fatalf("[%s] %s: got count=%d, want %d",
						testutil.ErrCodeInv10TenantCrossLeak, tc.name, gotCount, tc.wantCount)
				}
			})
		}
	})
}

func TestInvariant_INV10_CrossTenantAccountIsolationIdenticalLocalIDs(t *testing.T) {
	h := testutil.NewTestHarness(t)
	ctx := t.Context()

	const sharedAccountID = "acct-synth-inv10-shared"
	const meterID = "meter-synth-inv10-01"

	fxA := testutil.SeedAccountAndRehydrate(t, h, testutil.SeedOpts{
		TenantID:   "tenant-synth-inv10-a",
		AccountID:  sharedAccountID,
		MeterID:    meterID,
		QuotaLimit: inv10QuotaOneMillion,
	})
	fxB := testutil.SeedAccountAndRehydrate(t, h, testutil.SeedOpts{
		TenantID:   "tenant-synth-inv10-b",
		AccountID:  sharedAccountID,
		MeterID:    meterID,
		QuotaLimit: inv10QuotaHalfMillion,
	})
	p, _, _ := startProdPipelineWithConsumer(ctx, t, h, "inv10-iso")
	now := time.Now().UTC().Add(-time.Minute)

	respA, err := p.Server.Client.IngestUsage(ctx, newUsageRequest(fxA, "idem-synth-inv10-tenant-a-01", int64(inv10TenantAUnits), now))
	if err != nil || !respA.GetAdmitted() {
		t.Fatalf("[%s] Ingest for Tenant A failed: %v", testutil.ErrCodeInv10TenantCrossLeak, err)
	}

	waitForDrainedConsumedUnits(ctx, t, h, fxA, testutil.ErrCodeInv10TenantCrossLeak, 1, inv10TenantAUnits)

	consumedB, err := h.Store.GetTotalConsumedUnits(ctx, fxB.TenantID, sharedAccountID)
	if err != nil {
		t.Fatalf("[%s] GetTotalConsumedUnits(B) failed: %v", testutil.ErrCodeInv10TenantCrossLeak, err)
	}
	if consumedB != 0 {
		t.Fatalf("[%s] CRITICAL: Tenant B consumed units corrupted by Tenant A! Expected 0, got %d",
			testutil.ErrCodeInv10TenantCrossLeak, consumedB)
	}

	respB, err := p.Server.Client.IngestUsage(ctx, newUsageRequest(fxB, "idem-synth-inv10-tenant-b-01", int64(inv10TenantBUnits), now.Add(time.Second)))
	if err != nil || !respB.GetAdmitted() {
		t.Fatalf("[%s] Ingest for Tenant B failed: %v", testutil.ErrCodeInv10TenantCrossLeak, err)
	}

	waitForDrainedConsumedUnits(ctx, t, h, fxB, testutil.ErrCodeInv10TenantCrossLeak, 1, inv10TenantBUnits)
}

func TestInvariant_INV10_IdenticalIdempotencyKeysAcrossTenantsIndependent(t *testing.T) {
	h := testutil.NewTestHarness(t)
	ctx := t.Context()

	const accID = "acct-synth-inv10-idem"
	const meterID = "meter-synth-inv10-02"
	const sharedIdemKey = "idem-synth-inv10-common-001"

	fx1 := testutil.SeedAccountAndRehydrate(t, h, testutil.SeedOpts{
		TenantID:   "tenant-synth-inv10-01",
		AccountID:  accID,
		MeterID:    meterID,
		QuotaLimit: inv10QuotaOneMillion,
	})
	fx2 := testutil.SeedAccountAndRehydrate(t, h, testutil.SeedOpts{
		TenantID:   "tenant-synth-inv10-02",
		AccountID:  accID,
		MeterID:    meterID,
		QuotaLimit: inv10QuotaOneMillion,
	})
	p, _, _ := startProdPipelineWithConsumer(ctx, t, h, "inv10-idem")
	now := time.Now().UTC().Add(-time.Minute)

	resp1, err := p.Server.Client.IngestUsage(ctx, newUsageRequest(fx1, sharedIdemKey, int64(inv10IdemTenant1Units), now))
	if err != nil || !resp1.GetAdmitted() {
		t.Fatalf("[%s] ingest for tenant 1 failed: %v", testutil.ErrCodeInv10TenantCrossLeak, err)
	}

	resp2, err := p.Server.Client.IngestUsage(ctx, newUsageRequest(fx2, sharedIdemKey, int64(inv10IdemTenant2Units), now))
	if err != nil || !resp2.GetAdmitted() {
		t.Fatalf("[%s] ingest for tenant 2 failed: %v", testutil.ErrCodeInv10TenantCrossLeak, err)
	}

	waitForDrainedConsumedUnits(ctx, t, h, fx1, testutil.ErrCodeInv10TenantCrossLeak, 1, inv10IdemTenant1Units)
	waitForDrainedConsumedUnits(ctx, t, h, fx2, testutil.ErrCodeInv10TenantCrossLeak, 1, inv10IdemTenant2Units)
}

func TestInvariant_INV10_ConcurrentCrossTenantStress(t *testing.T) {
	h := testutil.NewTestHarness(t)
	ctx := t.Context()

	tenants := [...]string{
		"tenant-synth-stress-01",
		"tenant-synth-stress-02",
		"tenant-synth-stress-03",
		"tenant-synth-stress-04",
	}
	const sharedAcc = "acct-synth-inv10-parallel"
	const meterID = "meter-synth-inv10-03"

	fixtures := make([]testutil.SeedFixture, len(tenants))
	for i, tenant := range tenants {
		fixtures[i] = testutil.SeedAccountAndRehydrate(t, h, testutil.SeedOpts{
			TenantID:   tenant,
			AccountID:  sharedAcc,
			MeterID:    meterID,
			QuotaLimit: inv10QuotaFiveMillion,
		})
	}
	p, _, _ := startProdPipelineWithConsumer(ctx, t, h, "inv10-stress")
	now := time.Now().UTC().Add(-time.Minute)

	testutil.RunConcurrent(inv10StressTenantCount*inv10StressReqsPerTen, func(idx int) {
		fx := fixtures[idx/inv10StressReqsPerTen]
		reqIdx := idx % inv10StressReqsPerTen
		resp, err := p.Server.Client.IngestUsage(ctx, newUsageRequest(
			fx,
			fmt.Sprintf("idem-synth-conc-%s-%02d", fx.TenantID, reqIdx),
			int64(inv10StressUnitsPerReq),
			now,
		))
		if err != nil || !resp.GetAdmitted() {
			t.Errorf("[%s] ingest for %s failed: %v", testutil.ErrCodeInv10TenantCrossLeak, fx.TenantID, err)
		}
	})

	expectedConsumedPerTenant := testutil.MicroUnit(inv10StressReqsPerTen) * inv10StressUnitsPerReq
	for _, fx := range fixtures {
		waitForDrainedConsumedUnits(ctx, t, h, fx, testutil.ErrCodeInv10TenantCrossLeak, inv10StressReqsPerTen, expectedConsumedPerTenant)
	}
}

func TestInvariant_INV10_GetActiveTenantsUnderRLS(t *testing.T) {
	h := testutil.NewTestHarness(t)
	ctx := t.Context()

	tenantUUID := uuid.NewV7()
	if err := h.Repo.CreateTenant(ctx, new(domain.Tenant{
		TenantID:  tenantUUID,
		Name:      "tenant-synth-rls-discovery",
		Status:    domain.TenantStatusActive,
		CreatedAt: testutil.SynthEpoch,
		UpdatedAt: testutil.SynthEpoch,
	})); err != nil {
		t.Fatalf("failed creating active tenant: %v", err)
	}

	testutil.WithAppRole(ctx, t, h.DBPool, func(conn *pgxpool.Conn) {
		var directCount int
		if err := conn.QueryRow(ctx, testutil.CountActiveTenantsSQL).Scan(&directCount); err != nil {
			t.Fatalf("querying tenants under RLS failed: %v", err)
		}
		if directCount != 0 {
			t.Fatalf("expected 0 visible rows from tenants table under app role without tenant context, got %d", directCount)
		}

		rows, err := conn.Query(ctx, testutil.SelectActiveTenantsFnSQL)
		if err != nil {
			t.Fatalf("calling fn_get_active_tenants() under app role failed: %v", err)
		}
		discoveredTenants, err := pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
		if err != nil {
			t.Fatalf("collecting discovered tenants failed: %v", err)
		}
		if !slices.Contains(discoveredTenants, tenantUUID) {
			t.Fatalf("expected active tenant %s in discovered tenants, got %v", tenantUUID, discoveredTenants)
		}
	})

	repoTenants, err := h.Repo.GetActiveTenants(ctx)
	if err != nil {
		t.Fatalf("repo.GetActiveTenants failed: %v", err)
	}
	if !slices.Contains(repoTenants, tenantUUID) {
		t.Fatalf("expected active tenant %s in repo.GetActiveTenants, got %v", tenantUUID, repoTenants)
	}
}
