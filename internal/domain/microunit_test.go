package domain

import (
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"math"
	"testing"
	"testing/quick"
)

func TestSafeAdd(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		expectedErr                  error
		name                         string
		accumulated, delta, expected int64
	}{
		{expectedErr: nil, name: "Normal positive addition", accumulated: 100, delta: 50, expected: 150},
		{expectedErr: nil, name: "Add to zero", accumulated: 0, delta: 1, expected: 1},
		{expectedErr: nil, name: "Add to negative", accumulated: -50, delta: 100, expected: 50},
		{expectedErr: nil, name: "Exact MaxInt64 boundary", accumulated: math.MaxInt64 - 10, delta: 10, expected: math.MaxInt64},
		{expectedErr: ErrAmountOverflow, name: "Overflow by 1", accumulated: math.MaxInt64, delta: 1, expected: math.MaxInt64},
		{expectedErr: ErrAmountOverflow, name: "Overflow by delta", accumulated: math.MaxInt64 - 5, delta: 6, expected: math.MaxInt64 - 5},
		{expectedErr: ErrAmountOverflow, name: "Large overflow", accumulated: math.MaxInt64 - 100, delta: 101, expected: math.MaxInt64 - 100},
		{expectedErr: ErrNonPositiveAmount, name: "Zero delta rejected", accumulated: 100, delta: 0, expected: 100},
		{expectedErr: ErrNonPositiveAmount, name: "Negative delta rejected", accumulated: 100, delta: -1, expected: 100},
		{expectedErr: ErrNonPositiveAmount, name: "MinInt64 delta rejected", accumulated: 100, delta: math.MinInt64, expected: 100},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := SafeAdd(tt.accumulated, tt.delta)
			if !errors.Is(err, tt.expectedErr) {
				t.Fatalf("expected err %v, got %v", tt.expectedErr, err)
			}
			if got != tt.expected {
				t.Fatalf("expected sum %d, got %d", tt.expected, got)
			}
		})
	}
}

func TestProperty_SafeAddMonotonicity(t *testing.T) {
	t.Parallel()

	property := func(accumulated int64, delta int64) bool {
		if delta <= 0 {
			_, err := SafeAdd(accumulated, delta)
			return errors.Is(err, ErrNonPositiveAmount)
		}
		if accumulated > 0 && delta > math.MaxInt64-accumulated {
			res, err := SafeAdd(accumulated, delta)
			return errors.Is(err, ErrAmountOverflow) && res == accumulated
		}
		res, err := SafeAdd(accumulated, delta)
		return err == nil && res == accumulated+delta
	}

	if err := quick.Check(property, new(quick.Config{MaxCount: 10000})); err != nil {
		t.Fatalf("Property SafeAdd failed: %v", err)
	}
}

func TestNoFloatingPointInDomainMath(t *testing.T) {
	t.Parallel()

	fset := token.NewFileSet()
	node, err := parser.ParseFile(fset, "microunit.go", nil, parser.ParseComments)
	if err != nil {
		t.Fatalf("failed to parse microunit.go: %v", err)
	}

	for n := range ast.Preorder(node) {
		if ident, ok := n.(*ast.Ident); ok {
			if ident.Name == "float32" || ident.Name == "float64" {
				t.Fatalf("NFR-002 Violation: prohibited floating-point type found in domain/microunit.go: %s", ident.Name)
			}
		}
	}
}
