package admission

import (
	_ "embed"

	"github.com/redis/go-redis/v9"
)

//go:embed scripts/admit_event.lua
var AdmitEventScript string

//go:embed scripts/rehydrate_quota.lua
var RehydrateQuotaScript string

//go:embed scripts/refund_quota.lua
var RefundQuotaScript string

//go:embed scripts/claim_idempotency.lua
var ClaimIdempotencyScript string

//go:embed scripts/finalize_idempotency.lua
var FinalizeIdempotencyScript string

//go:embed scripts/release_idempotency.lua
var ReleaseIdempotencyScript string

var (
	admitEventScript          = redis.NewScript(AdmitEventScript)
	rehydrateScript           = redis.NewScript(RehydrateQuotaScript)
	refundQuotaScript         = redis.NewScript(RefundQuotaScript)
	claimIdempotencyScript    = redis.NewScript(ClaimIdempotencyScript)
	finalizeIdempotencyScript = redis.NewScript(FinalizeIdempotencyScript)
	releaseIdempotencyScript  = redis.NewScript(ReleaseIdempotencyScript)
)
