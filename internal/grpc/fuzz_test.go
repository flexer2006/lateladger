package grpcservice

import (
	"cmp"
	"crypto/sha256"
	"math"
	"testing"
	"time"
	"uuid"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	ingestv1 "github.com/flexer2006/lateledger/api/proto/lateledger/ingest/v1"
	"github.com/flexer2006/lateledger/internal/domain"
)

const (
	fuzzSHA256HexLen = sha256.Size * 2
	fuzzMaxSafeLua   = int64(9007199254740991)
)

func mustMarshalSeed(f *testing.F, msg proto.Message) []byte {
	f.Helper()
	data, err := proto.Marshal(msg)
	if err != nil {
		f.Fatalf("marshal fuzz seed: %v", err)
	}
	return data
}

func FuzzIngestProtobuf(f *testing.F) {
	validTenant := uuid.New().String()
	now := time.Now().UTC()

	f.Add(mustMarshalSeed(f, new(ingestv1.IngestUsageRequest{
		TenantId:       validTenant,
		AccountId:      "acct-synth-100",
		MeterId:        "meter-synth-001",
		DeltaMicro:     50000,
		IdempotencyKey: "idem-synth-001",
		EventTime:      timestamppb.New(now),
	})))
	f.Add([]byte{})
	f.Add([]byte{0x08, 0x96, 0x01, 0x12, 0x04})
	f.Add(mustMarshalSeed(f, new(ingestv1.IngestUsageRequest{
		TenantId:       uuid.Nil().String(),
		AccountId:      "",
		MeterId:        "",
		DeltaMicro:     -100,
		IdempotencyKey: "",
		EventTime:      timestamppb.New(time.Unix(0, 0)),
	})))
	f.Add(mustMarshalSeed(f, new(ingestv1.IngestUsageRequest{
		TenantId:       validTenant,
		AccountId:      "acct-synth-max-lua",
		MeterId:        "meter-synth-002",
		DeltaMicro:     fuzzMaxSafeLua,
		IdempotencyKey: "idem-synth-max-lua",
		EventTime:      timestamppb.New(now.Add(-10 * time.Minute)),
	})))
	f.Add(mustMarshalSeed(f, new(ingestv1.IngestUsageRequest{
		TenantId:       validTenant,
		AccountId:      "acct-synth-overflow",
		MeterId:        "meter-synth-003",
		DeltaMicro:     math.MaxInt64,
		IdempotencyKey: "idem-synth-max-int64",
		EventTime:      timestamppb.New(now),
	})))
	f.Add(mustMarshalSeed(f, new(ingestv1.IngestUsageRequest{
		TenantId:       validTenant,
		AccountId:      "acct-synth-skew",
		MeterId:        "meter-synth-004",
		DeltaMicro:     1,
		IdempotencyKey: "idem-synth-skew-exact",
		EventTime:      timestamppb.New(now.Add(domain.MaxFutureClockSkew)),
	})))
	f.Add(mustMarshalSeed(f, new(ingestv1.IngestUsageRequest{
		TenantId:       validTenant,
		AccountId:      "acct-synth-stale",
		MeterId:        "meter-synth-005",
		DeltaMicro:     10,
		IdempotencyKey: "idem-synth-stale-exact",
		EventTime:      timestamppb.New(now.Add(-domain.MaxHistoricalAge)),
	})))

	f.Fuzz(func(t *testing.T, data []byte) {
		req := new(ingestv1.IngestUsageRequest)
		if err := proto.Unmarshal(data, req); err != nil {
			return
		}

		parsedUUID, parseErr := uuid.Parse(req.GetTenantId())
		isTenantValid := parseErr == nil && parsedUUID != uuid.Nil()
		isAccountValid := domain.ValidateIdentifier(req.GetAccountId()) == nil
		isMeterValid := domain.ValidateIdentifier(req.GetMeterId()) == nil
		effectiveDelta := cmp.Or(req.GetDeltaMicro(), req.GetAmount())
		isDeltaPositive := effectiveDelta > 0

		idemKey := req.GetIdempotencyKey()
		isIdemValid := domain.ValidateIdempotencyKey(idemKey) == nil
		if isIdemValid {
			fp := domain.IdempotencyKey(idemKey)
			if len(fp) != fuzzSHA256HexLen {
				t.Fatalf("expected %d-char hex digest, got %d chars: %s", fuzzSHA256HexLen, len(fp), fp)
			}
			if isTenantValid {
				scopedFp := domain.ScopedFingerprint(req.GetTenantId(), idemKey)
				if len(scopedFp) != fuzzSHA256HexLen {
					t.Fatalf("expected %d-char scoped hex digest, got %d chars: %s", fuzzSHA256HexLen, len(scopedFp), scopedFp)
				}
			}
		}

		if req.GetEventTime() != nil && req.GetEventTime().CheckValid() == nil {
			eventTime := req.GetEventTime().AsTime().UTC()
			evalNow := time.Now().UTC()

			skewErr := ValidateClockSkew(eventTime, evalNow)
			ingressErr := domain.ValidateIngressTimestamp(eventTime, evalNow)

			if eventTime.After(evalNow.Add(MaxFutureSkew)) {
				if skewErr == nil || ingressErr == nil {
					t.Fatalf("accepted future skew beyond +%s: eventTime=%v, now=%v", MaxFutureSkew, eventTime, evalNow)
				}
			}
			if eventTime.Before(evalNow.Add(-MaxStaleAge)) {
				if skewErr == nil || ingressErr == nil {
					t.Fatalf("accepted stale event older than %s: eventTime=%v, now=%v", MaxStaleAge, eventTime, evalNow)
				}
			}
		}

		reEncoded, mErr := proto.Marshal(req)
		if mErr != nil {
			t.Fatalf("re-marshal failed: %v", mErr)
		}
		req2 := new(ingestv1.IngestUsageRequest)
		if uErr := proto.Unmarshal(reEncoded, req2); uErr != nil {
			t.Fatalf("re-unmarshal failed: %v", uErr)
		}
		if req.GetDeltaMicro() != req2.GetDeltaMicro() {
			t.Fatalf("roundtrip delta mismatch: %d vs %d", req.GetDeltaMicro(), req2.GetDeltaMicro())
		}

		handler := NewIngestHandler(noopAdmitter{}, noopProducer{}, nil, nil, nil)
		resp, ingestErr := handler.IngestUsage(t.Context(), req)

		hasInvalidField := !isTenantValid || !isAccountValid || !isMeterValid ||
			!isDeltaPositive || !isIdemValid ||
			req.GetEventTime() == nil || req.GetEventTime().CheckValid() != nil

		if hasInvalidField {
			if ingestErr == nil {
				t.Fatalf("IngestUsage accepted invalid request: tenantValid=%v acct=%q meter=%q delta=%d",
					isTenantValid, req.GetAccountId(), req.GetMeterId(), effectiveDelta)
			}
			st, ok := status.FromError(ingestErr)
			if !ok || st.Code() != codes.InvalidArgument {
				t.Fatalf("expected InvalidArgument status error for invalid request, got code: %v (err: %v)", st.Code(), ingestErr)
			}
		} else if ingestErr == nil {
			if resp == nil || !resp.Admitted {
				t.Fatalf("expected admitted response for valid request, got: %v", resp)
			}
		}
	})
}
