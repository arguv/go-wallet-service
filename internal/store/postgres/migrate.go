package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"

	"github.com/jackc/pgx/v5"
	_ "github.com/jackc/pgx/v5/stdlib" // database/sql driver "pgx" for goose
	"github.com/pressly/goose/v3"
	"github.com/pressly/goose/v3/lock"

	"github.com/arguv/go-wallet-service/migrations"
)

// AppRoleName is the restricted runtime role; migrations must not run as it.
const AppRoleName = "wallet_app"

func provider(ownerDSN string) (*goose.Provider, *sql.DB, error) {
	cfg, err := pgx.ParseConfig(ownerDSN)
	if err != nil {
		return nil, nil, errors.New("migrate: invalid database URL")
	}
	if cfg.User == AppRoleName {
		return nil, nil, errors.New("migrate: refusing to run as the restricted application role; use the owner role DSN")
	}
	db, err := sql.Open("pgx", ownerDSN)
	if err != nil {
		return nil, nil, fmt.Errorf("migrate: open: %w", err)
	}
	locker, err := lock.NewPostgresSessionLocker()
	if err != nil {
		_ = db.Close()
		return nil, nil, err
	}
	p, err := goose.NewProvider(goose.DialectPostgres, db, migrations.FS, goose.WithSessionLocker(locker))
	if err != nil {
		_ = db.Close()
		return nil, nil, fmt.Errorf("migrate: provider: %w", err)
	}
	return p, db, nil
}

// Migrate applies all pending migrations as the owner role under goose's
// PostgreSQL advisory session lock (R-F-3).
func Migrate(ctx context.Context, ownerDSN string, log *slog.Logger) error {
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	p, db, err := provider(ownerDSN)
	if err != nil {
		return err
	}
	defer func() { _ = db.Close() }()
	res, err := p.Up(ctx)
	if err != nil {
		return fmt.Errorf("migrate: up: %w", err)
	}
	for _, r := range res {
		log.InfoContext(ctx, "migration applied", "version", r.Source.Version, "file", r.Source.Path, "duration_ms", r.Duration.Milliseconds())
	}
	return nil
}

// MigrationStatus is one migration's state.
type MigrationStatus struct {
	Version int64
	File    string
	Applied bool
}

// Status lists migrations and whether they are applied.
func Status(ctx context.Context, ownerDSN string) ([]MigrationStatus, error) {
	p, db, err := provider(ownerDSN)
	if err != nil {
		return nil, err
	}
	defer func() { _ = db.Close() }()
	st, err := p.Status(ctx)
	if err != nil {
		return nil, fmt.Errorf("migrate: status: %w", err)
	}
	out := make([]MigrationStatus, 0, len(st))
	for _, s := range st {
		out = append(out, MigrationStatus{Version: s.Source.Version, File: s.Source.Path, Applied: s.State == goose.StateApplied})
	}
	return out, nil
}
