//go:build integration

package e2e

import (
	"testing"

	"github.com/flexer2006/lateledger/tests/testutil"
)

func TestMain(m *testing.M) { testutil.VerifyIntegrationTestMain(m) }
