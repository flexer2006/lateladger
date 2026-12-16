package domain

import "math"

type MicroUnit int64

func SafeAdd(accumulated int64, delta int64) (int64, error) {
	if delta <= 0 {
		return accumulated, ErrNonPositiveAmount
	}
	if accumulated > 0 && delta > math.MaxInt64-accumulated {
		return accumulated, ErrAmountOverflow
	}
	return accumulated + delta, nil
}
