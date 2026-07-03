package migrations

import "embed"

// FS embeds all SQL migration files for use with golang-migrate.
// This file lives alongside the migration SQL files so the embed path is correct.
//
//go:embed *.sql
var FS embed.FS
