package migrations

import _ "embed"

//go:embed 001_init.sql
var InitSQL string

//go:embed 002_durable_workers.sql
var DurableWorkersSQL string

var AllSQL = []string{InitSQL, DurableWorkersSQL}
