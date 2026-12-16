package migrations

import _ "embed"

//go:embed 001_initial_schema.up.sql
var InitialSchemaUpSQL string

//go:embed 001_initial_schema.down.sql
var InitialSchemaDownSQL string

type Migration struct {
	UpSQL, DownSQL, Name string
	Version              int64
}

var All = [...]Migration{
	{
		Version: 1,
		Name:    "initial_schema",
		UpSQL:   InitialSchemaUpSQL,
		DownSQL: InitialSchemaDownSQL,
	},
}
