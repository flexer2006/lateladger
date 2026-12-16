//go:build integration

package testutil

import (
	"testing"
)

func TestMain(m *testing.M) { VerifyIntegrationTestMain(m) }
