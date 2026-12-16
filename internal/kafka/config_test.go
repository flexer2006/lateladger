package kafka

import (
	"net"
	"strconv"
	"testing"
)

func TestParseRequiredAcks(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		name, raw string
		want      int
		wantErr   bool
	}{
		{name: "empty_defaults_to_all", raw: "", want: RequiredAcksAll},
		{name: "keyword_all", raw: "all", want: RequiredAcksAll},
		{name: "keyword_all_upper", raw: " ALL ", want: RequiredAcksAll},
		{name: "numeric_all", raw: "-1", want: RequiredAcksAll},
		{name: "keyword_leader", raw: "leader", want: RequiredAcksLeader},
		{name: "numeric_leader", raw: "1", want: RequiredAcksLeader},
		{name: "keyword_none", raw: "none", want: RequiredAcksNone},
		{name: "numeric_none", raw: "0", want: RequiredAcksNone},
		{name: "custom_integer", raw: "2", want: 2},
		{name: "invalid_keyword", raw: "quorum", wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			got, err := ParseRequiredAcks(tc.raw)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error for %q, got nil", tc.raw)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error for %q: %v", tc.raw, err)
			}
			if got != tc.want {
				t.Fatalf("ParseRequiredAcks(%q) = %d, want %d", tc.raw, got, tc.want)
			}
		})
	}
}

type configValidationCase[T any] struct {
	mutate      func(*T)
	check       func(*testing.T, T)
	name        string
	expectError bool
}

func runConfigValidationTests[T any](
	t *testing.T,
	defaultFn func() T,
	validateFn func(*T) error,
	tests []configValidationCase[T],
) {
	t.Helper()
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			cfg := defaultFn()
			if tc.mutate != nil {
				tc.mutate(&cfg)
			}

			err := validateFn(&cfg)
			if tc.expectError {
				if err == nil {
					t.Fatal("expected validation error, got nil")
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected validation error: %v", err)
			}
			if tc.check != nil {
				tc.check(t, cfg)
			}
		})
	}
}

func TestProducerConfig_Validation(t *testing.T) {
	t.Parallel()

	tests := [...]configValidationCase[ProducerConfig]{
		{
			name: "valid_default",
			check: func(t *testing.T, c ProducerConfig) {
				t.Helper()
				wantBroker := net.JoinHostPort(DefaultBrokerHost, strconv.Itoa(DefaultBrokerPort))
				if len(c.Brokers) != 1 || c.Brokers[0] != wantBroker {
					t.Fatalf("expected default brokers [%q], got %v", wantBroker, c.Brokers)
				}
			},
		},
		{
			name: "invalid_required_acks",
			mutate: func(c *ProducerConfig) {
				c.RequiredAcks = RequiredAcksLeader
			},
			expectError: true,
		},
		{
			name: "empty_brokers",
			mutate: func(c *ProducerConfig) {
				c.Brokers = nil
			},
			expectError: true,
		},
		{
			name: "empty_topic",
			mutate: func(c *ProducerConfig) {
				c.Topic = ""
			},
			expectError: true,
		},
		{
			name: "zero_timeout_defaults",
			mutate: func(c *ProducerConfig) {
				c.RequestTimeout = 0
			},
			check: func(t *testing.T, c ProducerConfig) {
				t.Helper()
				if c.RequestTimeout != DefaultRequestTimeout {
					t.Fatalf("expected %v timeout, got %v", DefaultRequestTimeout, c.RequestTimeout)
				}
			},
		},
	}

	runConfigValidationTests(t, DefaultProducerConfig, (*ProducerConfig).Validate, tests[:])
}

func TestConsumerConfig_Validation(t *testing.T) {
	t.Parallel()

	tests := [...]configValidationCase[ConsumerConfig]{
		{
			name: "valid_default",
			check: func(t *testing.T, c ConsumerConfig) {
				t.Helper()
				wantBroker := net.JoinHostPort(DefaultBrokerHost, strconv.Itoa(DefaultBrokerPort))
				if len(c.Brokers) != 1 || c.Brokers[0] != wantBroker {
					t.Fatalf("expected default brokers [%q], got %v", wantBroker, c.Brokers)
				}
			},
		},
		{
			name: "empty_brokers",
			mutate: func(c *ConsumerConfig) {
				c.Brokers = nil
			},
			expectError: true,
		},
		{
			name: "empty_topic",
			mutate: func(c *ConsumerConfig) {
				c.Topic = ""
			},
			expectError: true,
		},
		{
			name: "empty_consumer_group",
			mutate: func(c *ConsumerConfig) {
				c.ConsumerGroup = ""
			},
			expectError: true,
		},
		{
			name: "zero_batch_size",
			mutate: func(c *ConsumerConfig) {
				c.BatchSize = 0
			},
			expectError: true,
		},
		{
			name: "negative_max_consume_retries",
			mutate: func(c *ConsumerConfig) {
				c.MaxConsumeRetries = -1
			},
			expectError: true,
		},
		{
			name: "non_positive_timeouts_default",
			mutate: func(c *ConsumerConfig) {
				c.PollTimeout = 0
				c.CommitTimeout = 0
				c.DrainGracePeriod = 0
			},
			check: func(t *testing.T, c ConsumerConfig) {
				t.Helper()
				if c.PollTimeout != DefaultPollTimeout {
					t.Fatalf("expected PollTimeout %v, got %v", DefaultPollTimeout, c.PollTimeout)
				}
				if c.CommitTimeout != DefaultCommitTimeout {
					t.Fatalf("expected CommitTimeout %v, got %v", DefaultCommitTimeout, c.CommitTimeout)
				}
				if c.DrainGracePeriod != DefaultDrainGracePeriod {
					t.Fatalf("expected DrainGracePeriod %v, got %v", DefaultDrainGracePeriod, c.DrainGracePeriod)
				}
			},
		},
	}

	runConfigValidationTests(t, DefaultConsumerConfig, (*ConsumerConfig).Validate, tests[:])
}
