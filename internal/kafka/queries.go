package kafka

import (
	_ "embed"
	"strings"
)

var (
	//go:embed sql/upsert_fencing_token.sql
	upsertFencingTokenSQL string

	//go:embed sql/lock_inbox.sql
	lockInboxSQL string

	//go:embed sql/set_tenant.sql
	setTenantSQL string

	trimmedSetTenantSQL = strings.TrimSpace(setTenantSQL)
)
