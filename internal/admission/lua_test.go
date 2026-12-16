package admission_test

import (
	jsonv2 "encoding/json/v2"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

const (
	luaOutputParts  = 2
	luaDecimalBase  = 10
	luaInt64BitSize = 64
)

func buildLuaHarness(t *testing.T, setupLua, scriptToTest string, keys, args []string, trailer string) string {
	t.Helper()

	var sb strings.Builder
	sb.WriteString(`
local storage = {}

redis = {
    call = function(cmd, key, ...)
        local a = {...}
        if cmd == "EXISTS" then
            return (storage[key] ~= nil) and 1 or 0
        elseif cmd == "HGET" then
            local field = a[1]
            if not storage[key] then return nil end
            return storage[key][field]
        elseif cmd == "HSET" then
            storage[key] = storage[key] or {}
            for i = 1, #a, 2 do
                storage[key][a[i]] = tostring(a[i+1])
            end
            return 1
        elseif cmd == "EXPIRE" then
            if storage[key] ~= nil then
                storage[key]["__ttl"] = tostring(a[1])
                return 1
            end
            return 0
        elseif cmd == "PEXPIRE" then
            if storage[key] ~= nil then
                storage[key]["__pttl_ms"] = tostring(a[1])
                return 1
            end
            return 0
        elseif cmd == "DEL" then
            if storage[key] ~= nil then
                storage[key] = nil
                return 1
            end
            return 0
        end
        error("unsupported command: " .. tostring(cmd))
    end
}

` + setupLua + `

KEYS = {}
`)
	for i, k := range keys {
		sb.WriteString(`KEYS[` + strconv.Itoa(i+1) + `] = "` + k + "\"\n")
	}
	sb.WriteString("ARGV = {}\n")
	for i, a := range args {
		sb.WriteString(`ARGV[` + strconv.Itoa(i+1) + `] = "` + a + "\"\n")
	}

	sb.WriteString(`
local fn, err = loadfile("` + scriptToTest + `")
if not fn then
    io.stderr:write("loadfile error: " .. tostring(err) .. "\n")
    os.exit(1)
end

local res = fn()
` + trailer)

	return sb.String()
}

func runLuaWithStorage(t *testing.T, setupLua, scriptToTest string, keys, args []string) []int64 {
	t.Helper()

	trailer := `
if type(res) == "table" then
    local out = "["
    for i, v in ipairs(res) do
        if i > 1 then out = out .. "," end
        out = out .. tostring(v)
    end
    out = out .. "]"
    print(out)
else
    print("[" .. tostring(res) .. "]")
end
`
	luaCode := buildLuaHarness(t, setupLua, scriptToTest, keys, args, trailer)
	cmd := exec.CommandContext(t.Context(), "/usr/bin/lua", "-e", luaCode)
	output, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("lua execution failed: %v, output: %s", err, string(output))
	}

	var parsed []int64
	if unmarshalErr := jsonv2.Unmarshal(output, &parsed); unmarshalErr != nil {
		t.Fatalf("failed parsing lua JSON output %q: %v", string(output), unmarshalErr)
	}
	return parsed
}

func runLuaWithStringTuple(t *testing.T, setupLua, scriptToTest string, keys, args []string) []string {
	t.Helper()

	trailer := `
if type(res) == "table" then
    local out = "["
    for i, v in ipairs(res) do
        if i > 1 then out = out .. "," end
        out = out .. string.format("%q", tostring(v))
    end
    out = out .. "]"
    print(out)
else
    print("[" .. string.format("%q", tostring(res)) .. "]")
end
`
	luaCode := buildLuaHarness(t, setupLua, scriptToTest, keys, args, trailer)
	cmd := exec.CommandContext(t.Context(), "/usr/bin/lua", "-e", luaCode)
	output, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("lua execution failed: %v, output: %s", err, string(output))
	}

	var parsed []string
	if unmarshalErr := jsonv2.Unmarshal(output, &parsed); unmarshalErr != nil {
		t.Fatalf("failed parsing lua string JSON output %q: %v", string(output), unmarshalErr)
	}
	return parsed
}

func runLuaAndInspectField(t *testing.T, setupLua, scriptToTest string, keys, args []string, inspectKey, inspectField string) (int64, string) {
	t.Helper()

	trailer := `
local status = res
if type(res) == "table" then
    status = res[1]
end
local field_val = ""
if storage["` + inspectKey + `"] and storage["` + inspectKey + `"]["` + inspectField + `"] ~= nil then
    field_val = tostring(storage["` + inspectKey + `"]["` + inspectField + `"])
end
print(string.format("%d|%s", status, field_val))
`
	luaCode := buildLuaHarness(t, setupLua, scriptToTest, keys, args, trailer)
	cmd := exec.CommandContext(t.Context(), "/usr/bin/lua", "-e", luaCode)
	output, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("lua execution failed: %v, output: %s", err, string(output))
	}

	parts := strings.SplitN(strings.TrimSpace(string(output)), "|", luaOutputParts)
	if len(parts) != luaOutputParts {
		t.Fatalf("unexpected lua output %q", string(output))
	}
	status, parseErr := strconv.ParseInt(parts[0], luaDecimalBase, luaInt64BitSize)
	if parseErr != nil {
		t.Fatalf("failed parsing status %q: %v", parts[0], parseErr)
	}
	return status, parts[1]
}

func getScriptPath(t *testing.T, filename string) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatalf("getwd failed: %v", err)
	}
	path := filepath.Join(dir, "scripts", filename)
	if _, statErr := os.Stat(path); statErr != nil {
		t.Fatalf("script %s not found: %v", path, statErr)
	}
	return path
}

func TestLua_AdmitEvent_Scenarios(t *testing.T) {
	t.Parallel()

	script := getScriptPath(t, "admit_event.lua")
	keys := []string{"{t1:a1}:quota:m1"}

	cases := [...]struct {
		name, setup string
		args        []string
		want        []int64
		checkAll    bool
	}{
		{
			name:  "missing_key",
			setup: "",
			args:  []string{"100", "0", "0", "1"},
			want:  []int64{-1, 0, 0},
		},
		{
			name:     "epoch_mismatch",
			setup:    `redis.call('HSET', '{t1:a1}:quota:m1', 'balance', '1000', 'allow_overage', '0', 'overage_limit', '0', 'epoch', '2')`,
			args:     []string{"100", "0", "0", "1"},
			want:     []int64{-1, 0, 2},
			checkAll: true,
		},
		{
			name:     "successful_admission",
			setup:    `redis.call('HSET', '{t1:a1}:quota:m1', 'balance', '1000', 'allow_overage', '0', 'overage_limit', '0', 'epoch', '1')`,
			args:     []string{"250", "0", "0", "1"},
			want:     []int64{1, 750, 1},
			checkAll: true,
		},
		{
			name:     "quota_exceeded_no_overage",
			setup:    `redis.call('HSET', '{t1:a1}:quota:m1', 'balance', '100', 'allow_overage', '0', 'overage_limit', '0', 'epoch', '1')`,
			args:     []string{"250", "0", "0", "1"},
			want:     []int64{0, 100, 1},
			checkAll: true,
		},
		{
			name:     "allow_overage_within_limit",
			setup:    `redis.call('HSET', '{t1:a1}:quota:m1', 'balance', '50', 'allow_overage', '1', 'overage_limit', '-500', 'epoch', '1')`,
			args:     []string{"300", "1", "-500", "1"},
			want:     []int64{1, -250, 1},
			checkAll: true,
		},
		{
			name:     "allow_overage_exceeds_floor",
			setup:    `redis.call('HSET', '{t1:a1}:quota:m1', 'balance', '50', 'allow_overage', '1', 'overage_limit', '-500', 'epoch', '1')`,
			args:     []string{"600", "1", "-500", "1"},
			want:     []int64{0, 50, 1},
			checkAll: true,
		},
		{
			name:     "negative_balance_large_delta_no_overage_denied_not_overflow",
			setup:    `redis.call('HSET', '{t1:a1}:quota:m1', 'balance', '-5', 'allow_overage', '0', 'overage_limit', '0', 'epoch', '1')`,
			args:     []string{"9007199254740990", "0", "0", "1"},
			want:     []int64{0, -5, 1},
			checkAll: true,
		},
		{
			name:     "negative_balance_large_delta_with_overage_denied_not_overflow",
			setup:    `redis.call('HSET', '{t1:a1}:quota:m1', 'balance', '-5', 'allow_overage', '1', 'overage_limit', '-500', 'epoch', '1')`,
			args:     []string{"9007199254740990", "1", "-500", "1"},
			want:     []int64{0, -5, 1},
			checkAll: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			res := runLuaWithStorage(t, tc.setup, script, keys, tc.args)
			if len(res) != len(tc.want) {
				t.Fatalf("expected tuple len %d, got %v", len(tc.want), res)
			}
			if res[0] != tc.want[0] {
				t.Fatalf("expected status %d, got %v", tc.want[0], res)
			}
			if tc.checkAll && (res[1] != tc.want[1] || res[2] != tc.want[2]) {
				t.Fatalf("expected %v, got %v", tc.want, res)
			}
		})
	}
}

func TestLua_AdmitEvent_KeyAndArgGuards(t *testing.T) {
	t.Parallel()

	script := getScriptPath(t, "admit_event.lua")
	setup := `
redis.call('HSET', '{t1:a1}:quota:m1', 'balance', '1000', 'allow_overage', '0', 'overage_limit', '0', 'epoch', '1')
`

	cases := [...]struct {
		name       string
		keys, args []string
	}{
		{name: "empty_keys", keys: nil, args: []string{"100", "0", "0", "1"}},
		{name: "blank_key", keys: []string{""}, args: []string{"100", "0", "0", "1"}},
		{name: "missing_argv", keys: []string{"{t1:a1}:quota:m1"}, args: []string{"100", "0", "0"}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			res := runLuaWithStorage(t, setup, script, tc.keys, tc.args)
			if len(res) != 3 || res[0] != -2 || res[1] != 0 || res[2] != 0 {
				t.Fatalf("expected [-2, 0, 0], got %v", res)
			}
		})
	}
}

func TestLua_AdmitEvent_MissingOrCorruptHashFields(t *testing.T) {
	t.Parallel()

	script := getScriptPath(t, "admit_event.lua")
	keys := []string{"{t1:a1}:quota:m1"}
	args := []string{"100", "", "", "1"}

	cases := [...]struct {
		name, setup string
	}{
		{
			name:  "missing_epoch",
			setup: `redis.call('HSET', '{t1:a1}:quota:m1', 'balance', '1000', 'allow_overage', '0', 'overage_limit', '0')`,
		},
		{
			name:  "corrupt_epoch",
			setup: `redis.call('HSET', '{t1:a1}:quota:m1', 'balance', '1000', 'allow_overage', '0', 'overage_limit', '0', 'epoch', 'abc')`,
		},
		{
			name:  "missing_balance",
			setup: `redis.call('HSET', '{t1:a1}:quota:m1', 'allow_overage', '0', 'overage_limit', '0', 'epoch', '1')`,
		},
		{
			name:  "corrupt_balance",
			setup: `redis.call('HSET', '{t1:a1}:quota:m1', 'balance', 'nan', 'allow_overage', '0', 'overage_limit', '0', 'epoch', '1')`,
		},
		{
			name:  "missing_allow_overage",
			setup: `redis.call('HSET', '{t1:a1}:quota:m1', 'balance', '1000', 'overage_limit', '0', 'epoch', '1')`,
		},
		{
			name:  "missing_overage_limit",
			setup: `redis.call('HSET', '{t1:a1}:quota:m1', 'balance', '1000', 'allow_overage', '0', 'epoch', '1')`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			res := runLuaWithStorage(t, tc.setup, script, keys, args)
			if len(res) != 3 || res[0] != -1 {
				t.Fatalf("expected status -1, got %v", res)
			}
		})
	}
}

func TestLua_AdmitEvent_InvalidAmountsAndOverrides(t *testing.T) {
	t.Parallel()

	script := getScriptPath(t, "admit_event.lua")
	setup := `
redis.call('HSET', '{t1:a1}:quota:m1', 'balance', '1000', 'allow_overage', '0', 'overage_limit', '0', 'epoch', '1')
`
	keys := []string{"{t1:a1}:quota:m1"}

	cases := [...]struct {
		name string
		args []string
	}{
		{name: "zero_amount", args: []string{"0", "0", "0", "1"}},
		{name: "negative_amount", args: []string{"-5", "0", "0", "1"}},
		{name: "fractional_amount", args: []string{"1.5", "0", "0", "1"}},
		{name: "nan_amount", args: []string{"NaN", "0", "0", "1"}},
		{name: "inf_amount", args: []string{"Inf", "0", "0", "1"}},
		{name: "max_safe_lua_int_amount", args: []string{"9007199254740991", "0", "0", "1"}},
		{name: "invalid_allow_overage_override", args: []string{"10", "bogus", "0", "1"}},
		{name: "out_of_range_allow_overage_override", args: []string{"10", "2", "0", "1"}},
		{name: "invalid_overage_limit_override", args: []string{"10", "1", "10", "1"}},
		{name: "fractional_overage_limit_override", args: []string{"10", "1", "-1.5", "1"}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			res := runLuaWithStorage(t, setup, script, keys, tc.args)
			if len(res) != 3 || res[0] != -2 || res[2] != 1 {
				t.Fatalf("expected [-2, 0, 1], got %v", res)
			}
		})
	}
}

func TestLua_RehydrateQuota_MonotonicEpochFencing(t *testing.T) {
	t.Parallel()

	script := getScriptPath(t, "rehydrate_quota.lua")
	setup := `
redis.call('HSET', '{t1:a1}:quota:m1', 'balance', '500', 'allow_overage', '0', 'overage_limit', '0', 'epoch', '5')
`
	keys := []string{"{t1:a1}:quota:m1"}

	cases := [...]struct {
		name string
		args []string
		want int64
	}{
		{name: "stale_epoch_rejected", args: []string{"1000", "0", "0", "4", "86400"}, want: 0},
		{name: "newer_epoch_accepted", args: []string{"1000", "0", "0", "6", "86400"}, want: 1},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			res := runLuaWithStorage(t, setup, script, keys, tc.args)
			if len(res) != 1 || res[0] != tc.want {
				t.Fatalf("expected [%d], got %v", tc.want, res)
			}
		})
	}
}

type luaScalarCase struct {
	name, setup string
	keys, args  []string
	want        int64
}

func runLuaScalarCases(t *testing.T, script string, cases []luaScalarCase) {
	t.Helper()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			res := runLuaWithStorage(t, tc.setup, script, tc.keys, tc.args)
			if len(res) != 1 || res[0] != tc.want {
				t.Fatalf("expected [%d], got %v", tc.want, res)
			}
		})
	}
}

func TestLua_RehydrateQuota_InputGuards(t *testing.T) {
	t.Parallel()

	script := getScriptPath(t, "rehydrate_quota.lua")
	key := "{t1:a1}:quota:m1"

	cases := [...]luaScalarCase{
		{name: "empty_keys", keys: nil, args: []string{"100", "0", "0", "1", "60"}, want: 0},
		{name: "blank_key", keys: []string{""}, args: []string{"100", "0", "0", "1", "60"}, want: 0},
		{name: "missing_argv", keys: []string{key}, args: []string{"100", "0", "0"}, want: 0},
		{name: "fractional_balance", keys: []string{key}, args: []string{"100.5", "0", "0", "1"}, want: 0},
		{name: "nan_balance", keys: []string{key}, args: []string{"NaN", "0", "0", "1"}, want: 0},
		{name: "inf_balance", keys: []string{key}, args: []string{"Inf", "0", "0", "1"}, want: 0},
		{name: "max_safe_lua_int_balance", keys: []string{key}, args: []string{"9007199254740991", "0", "0", "1"}, want: 0},
		{name: "min_safe_lua_int_balance", keys: []string{key}, args: []string{"-9007199254740991", "0", "0", "1"}, want: 0},
		{name: "positive_overage_limit", keys: []string{key}, args: []string{"100", "10", "1", "1"}, want: 0},
		{name: "invalid_allow_overage", keys: []string{key}, args: []string{"100", "0", "2", "1"}, want: 0},
		{name: "negative_epoch", keys: []string{key}, args: []string{"100", "0", "0", "-1"}, want: 0},
		{name: "zero_ttl", keys: []string{key}, args: []string{"100", "0", "0", "1", "0"}, want: 0},
		{name: "fractional_ttl", keys: []string{key}, args: []string{"100", "0", "0", "1", "10.5"}, want: 0},
		{name: "corrupt_ttl", keys: []string{key}, args: []string{"100", "0", "0", "1", "abc"}, want: 0},
	}

	runLuaScalarCases(t, script, cases[:])
}

func TestLua_RefundQuota_HardenedGuards(t *testing.T) {
	t.Parallel()

	script := getScriptPath(t, "refund_quota.lua")
	key := "{t1:a1}:quota:m1"

	cases := [...]luaScalarCase{
		{name: "missing_key_valid_args", keys: []string{key}, args: []string{"200", "1"}, want: 1},
		{name: "empty_keys", keys: nil, args: []string{"100", "1"}, want: 0},
		{name: "blank_key", keys: []string{""}, args: []string{"100", "1"}, want: 0},
		{name: "missing_argv", keys: []string{key}, args: nil, want: 0},
		{name: "zero_refund", keys: []string{key}, args: []string{"0", "1"}, want: 0},
		{name: "negative_refund", keys: []string{key}, args: []string{"-10", "1"}, want: 0},
		{name: "fractional_refund", keys: []string{key}, args: []string{"1.5", "1"}, want: 0},
		{name: "nan_refund", keys: []string{key}, args: []string{"NaN", "1"}, want: 0},
		{name: "inf_refund", keys: []string{key}, args: []string{"Inf", "1"}, want: 0},
		{name: "max_safe_lua_int_refund", keys: []string{key}, args: []string{"9007199254740991", "1"}, want: 0},
		{name: "negative_expected_epoch", keys: []string{key}, args: []string{"10", "-1"}, want: 0},
		{name: "fractional_expected_epoch", keys: []string{key}, args: []string{"10", "1.5"}, want: 0},
		{name: "corrupt_expected_epoch", keys: []string{key}, args: []string{"10", "abc"}, want: 0},
		{
			name:  "missing_epoch_field",
			setup: `redis.call('HSET', '{t1:a1}:quota:m1', 'balance', '500')`,
			keys:  []string{key},
			args:  []string{"100", "1"},
			want:  0,
		},
		{
			name:  "missing_balance_field",
			setup: `redis.call('HSET', '{t1:a1}:quota:m1', 'epoch', '1')`,
			keys:  []string{key},
			args:  []string{"100", "1"},
			want:  0,
		},
		{
			name:  "epoch_mismatch",
			setup: `redis.call('HSET', '{t1:a1}:quota:m1', 'balance', '500', 'epoch', '2')`,
			keys:  []string{key},
			args:  []string{"100", "1"},
			want:  0,
		},
		{
			name:  "overflow_max_safe_lua_int",
			setup: `redis.call('HSET', '{t1:a1}:quota:m1', 'balance', '9007199254740990', 'epoch', '1')`,
			keys:  []string{key},
			args:  []string{"1", "1"},
			want:  0,
		},
	}

	runLuaScalarCases(t, script, cases[:])
}

func TestLua_ScriptFieldFormatting(t *testing.T) {
	t.Parallel()

	key := "{t1:a1}:quota:m1"
	cases := [...]struct {
		name, scriptFile, setup, wantField string
		args                               []string
		wantStatus                         int64
	}{
		{
			name:       "admit_event_large_safe_int",
			scriptFile: "admit_event.lua",
			setup:      `redis.call('HSET', '{t1:a1}:quota:m1', 'balance', '9007199254740990', 'allow_overage', '0', 'overage_limit', '0', 'epoch', '1')`,
			args:       []string{"500", "", "", "1"},
			wantStatus: 1,
			wantField:  "9007199254740490",
		},
		{
			name:       "rehydrate_same_epoch_preserves_balance",
			scriptFile: "rehydrate_quota.lua",
			setup:      `redis.call('HSET', '{t1:a1}:quota:m1', 'balance', '500', 'allow_overage', '0', 'overage_limit', '0', 'epoch', '5')`,
			args:       []string{"1000", "0", "0", "5", "86400"},
			wantStatus: 1,
			wantField:  "500",
		},
		{
			name:       "rehydrate_large_balance_formatting",
			scriptFile: "rehydrate_quota.lua",
			setup:      "",
			args:       []string{"100000000000000", "0", "0", "1", "86400"},
			wantStatus: 1,
			wantField:  "100000000000000",
		},
		{
			name:       "refund_large_balance_formatting",
			scriptFile: "refund_quota.lua",
			setup:      `redis.call('HSET', '{t1:a1}:quota:m1', 'balance', '100000000000000', 'epoch', '3')`,
			args:       []string{"500", "3"},
			wantStatus: 1,
			wantField:  "100000000000500",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			script := getScriptPath(t, tc.scriptFile)
			status, storedBal := runLuaAndInspectField(t, tc.setup, script, []string{key}, tc.args, key, "balance")
			if status != tc.wantStatus {
				t.Fatalf("expected status %d, got %d", tc.wantStatus, status)
			}
			if storedBal != tc.wantField {
				t.Fatalf("expected balance %q, got %q", tc.wantField, storedBal)
			}
		})
	}
}

func TestLua_ReleaseIdempotency_NonceCompareAndDelete(t *testing.T) {
	t.Parallel()

	script := getScriptPath(t, "release_idempotency.lua")
	key := "{t1}:idem:hash1"

	cases := [...]luaScalarCase{
		{name: "missing_key_idempotent", keys: []string{key}, args: []string{"nonce-1"}, want: 1},
		{name: "empty_keys_rejected", keys: nil, args: []string{"nonce-1"}, want: 0},
		{name: "empty_nonce_rejected", keys: []string{key}, args: []string{""}, want: 0},
		{
			name:  "matching_nonce_in_progress_deleted",
			setup: `redis.call('HSET', '{t1}:idem:hash1', 'state', 'IN_PROGRESS', 'nonce', 'nonce-1')`,
			keys:  []string{key},
			args:  []string{"nonce-1"},
			want:  1,
		},
		{
			name:  "mismatched_nonce_preserved",
			setup: `redis.call('HSET', '{t1}:idem:hash1', 'state', 'IN_PROGRESS', 'nonce', 'nonce-2')`,
			keys:  []string{key},
			args:  []string{"nonce-1"},
			want:  0,
		},
		{
			name:  "finalized_not_deleted_even_matching_nonce",
			setup: `redis.call('HSET', '{t1}:idem:hash1', 'state', 'FINALIZED', 'nonce', 'nonce-1')`,
			keys:  []string{key},
			args:  []string{"nonce-1"},
			want:  0,
		},
	}

	runLuaScalarCases(t, script, cases[:])
}

func TestLua_ClaimAndFinalizeIdempotency(t *testing.T) {
	t.Parallel()

	claimScript := getScriptPath(t, "claim_idempotency.lua")
	finalizeScript := getScriptPath(t, "finalize_idempotency.lua")
	key := "{t1}:idem:hash2"

	t.Run("claim_fresh_then_in_progress_then_conflict", func(t *testing.T) {
		t.Parallel()
		res := runLuaWithStringTuple(t, "", claimScript, []string{key}, []string{"fp-1", "nonce-1", "30000"})
		if len(res) != 9 || res[0] != "1" || res[1] != "IN_PROGRESS" || res[2] != "fp-1" || res[3] != "nonce-1" {
			t.Fatalf("expected claim status 1 IN_PROGRESS, got %v", res)
		}

		setupInProgress := `redis.call('HSET', '{t1}:idem:hash2', 'state', 'IN_PROGRESS', 'fingerprint', 'fp-1', 'nonce', 'nonce-1')`
		inProg := runLuaWithStringTuple(t, setupInProgress, claimScript, []string{key}, []string{"fp-1", "nonce-2", "30000"})
		if len(inProg) != 9 || inProg[0] != "2" || inProg[1] != "IN_PROGRESS" {
			t.Fatalf("expected in-progress status 2, got %v", inProg)
		}

		conflict := runLuaWithStringTuple(t, setupInProgress, claimScript, []string{key}, []string{"fp-other", "nonce-2", "30000"})
		if len(conflict) != 9 || conflict[0] != "4" {
			t.Fatalf("expected conflict status 4, got %v", conflict)
		}
	})

	t.Run("finalize_nonce_guard_and_replay", func(t *testing.T) {
		t.Parallel()
		setupInProgress := `redis.call('HSET', '{t1}:idem:hash2', 'state', 'IN_PROGRESS', 'fingerprint', 'fp-1', 'nonce', 'nonce-1')`
		badNonce := runLuaWithStorage(t, setupInProgress, finalizeScript, []string{key}, []string{"nonce-wrong", "fp-1", "ev-1", "500", "2", "0", "1", "60000"})
		if len(badNonce) != 1 || badNonce[0] != 0 {
			t.Fatalf("expected [0] for wrong nonce finalize, got %v", badNonce)
		}

		okFin := runLuaWithStorage(t, setupInProgress, finalizeScript, []string{key}, []string{"nonce-1", "fp-1", "ev-1", "500", "2", "0", "1", "60000"})
		if len(okFin) != 1 || okFin[0] != 1 {
			t.Fatalf("expected [1] for matching nonce finalize, got %v", okFin)
		}

		setupFinalized := `redis.call('HSET', '{t1}:idem:hash2', 'state', 'FINALIZED', 'fingerprint', 'fp-1', 'nonce', 'nonce-1', 'event_id', 'ev-1', 'remaining', '500', 'epoch', '2', 'degraded', '0', 'wal_persisted', '1')`
		res := runLuaWithStringTuple(t, setupFinalized, claimScript, []string{key}, []string{"fp-1", "nonce-2", "30000"})
		if len(res) != 9 || res[0] != "3" || res[4] != "ev-1" || res[5] != "500" || res[6] != "2" {
			t.Fatalf("expected finalized status 3 with ev-1 remaining=500 epoch=2, got %v", res)
		}
	})
}

func TestLua_ScriptTTLRecorded(t *testing.T) {
	t.Parallel()

	key := "{t1:a1}:quota:m1"
	status, ttlVal := runLuaAndInspectField(t, "", getScriptPath(t, "rehydrate_quota.lua"), []string{key}, []string{"100", "0", "0", "1", "172800"}, key, "__ttl")
	if status != 1 || ttlVal != "172800" {
		t.Fatalf("expected status=1 and __ttl=172800, got status=%d __ttl=%q", status, ttlVal)
	}

	idemKey := "{t1}:idem:hash3"
	statusClaim, pttlVal := runLuaAndInspectField(t, "", getScriptPath(t, "claim_idempotency.lua"), []string{idemKey}, []string{"fp-1", "nonce-1", "30000"}, idemKey, "__pttl_ms")
	if statusClaim != 1 || pttlVal != "30000" {
		t.Fatalf("expected status=1 and __pttl_ms=30000, got status=%d __pttl_ms=%q", statusClaim, pttlVal)
	}
}
