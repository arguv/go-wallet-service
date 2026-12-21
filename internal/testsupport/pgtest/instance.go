// Package pgtest is the embedded PostgreSQL 16 bootstrap for tests and dev
// tooling (architecture §16.2). It is never imported by production code.
//
// Binaries (PostgreSQL bundle and the embedded-postgres supervisor) are cached
// in work/.cache/postgres; runtime work directories live under
// work/.tmp/postgres; ports are allocated automatically (Port(0)); test
// instances have no persistent DataDir.
package pgtest

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"strconv"
	"strings"
	"time"

	embeddedpostgres "github.com/fergusstrange/embedded-postgres/v2"
	"github.com/jackc/pgx/v5"

	"github.com/arguv/go-wallet-service/internal/testsupport/workroot"
)

// Role and database names (architecture §6.1, AD-10).
const (
	OwnerRole  = "wallet_owner"
	AppRole    = "wallet_app"
	TemplateDB = "wallet_template_test"
	// Version is the pinned PostgreSQL distribution (ENV-PG-1).
	Version = embeddedpostgres.V16
)

// Options tune an Instance. The zero value is the disposable test setup.
type Options struct {
	// Logger receives PostgreSQL server output. Nil discards it.
	Logger io.Writer
	// DataDir makes the data directory persistent. Only `devenv -persist` sets
	// it; tests must leave it empty (ENV-PG-6).
	DataDir string
	// ExtraParameters are merged over the default start parameters.
	ExtraParameters map[string]string
}

// Instance is one running embedded PostgreSQL server plus generated role
// passwords. Passwords are random per instance and never written to disk by
// this package.
type Instance struct {
	pg            *embeddedpostgres.EmbeddedPostgres
	Info          embeddedpostgres.InstanceInfo
	SuperDSN      string
	Host          string
	Port          uint32
	superPassword string
	OwnerPassword string
	AppPassword   string
}

// DefaultParameters favour test speed; durability is irrelevant for
// disposable instances.
func DefaultParameters() map[string]string {
	return map[string]string{
		"max_connections":    "300",
		"fsync":              "off",
		"synchronous_commit": "off",
		"full_page_writes":   "off",
		"TimeZone":           "UTC",
	}
}

// Start launches PostgreSQL 16 on an automatically allocated loopback port.
// The server's lifetime is bound to lifetime (embedded-postgres StartContext
// semantics): cancelling it stops the server. Pass a long-lived context and
// call Close; do not pass a short setup timeout.
func Start(lifetime context.Context, opts Options) (*Instance, error) {
	root, err := workroot.Find()
	if err != nil {
		return nil, err
	}
	cacheDir, err := workroot.CacheDir(root, "postgres")
	if err != nil {
		return nil, err
	}
	workDir, err := workroot.TmpDir(root, "postgres")
	if err != nil {
		return nil, err
	}
	params := DefaultParameters()
	for k, v := range opts.ExtraParameters {
		params[k] = v
	}
	logger := opts.Logger
	if logger == nil {
		logger = io.Discard
	}
	superPW := RandomHex(16)
	cfg := embeddedpostgres.DefaultConfig().
		Version(Version).
		Port(0).
		Username("postgres").
		Password(superPW).
		Database("postgres").
		Locale("C").
		Encoding("UTF8").
		StartTimeout(5 * time.Minute). // first run downloads ~85 MB
		Storage(embeddedpostgres.Storage{CacheDir: cacheDir, WorkDir: workDir, DataDir: opts.DataDir}).
		StartParameters(params).
		Logger(logger)
	pg := embeddedpostgres.NewDatabase(cfg)
	if err := pg.StartContext(lifetime); err != nil {
		return nil, fmt.Errorf("pgtest: start embedded postgres %s: %w", Version, err)
	}
	info := pg.Info()
	u, err := url.Parse(info.ConnectionURL)
	if err != nil {
		_ = pg.Close()
		return nil, fmt.Errorf("pgtest: parse connection URL: %w", err)
	}
	host, _, err := net.SplitHostPort(u.Host)
	if err != nil {
		_ = pg.Close()
		return nil, fmt.Errorf("pgtest: parse host: %w", err)
	}
	return &Instance{
		pg:            pg,
		Info:          info,
		SuperDSN:      info.ConnectionURL,
		Host:          host,
		Port:          info.Port,
		superPassword: superPW,
		OwnerPassword: RandomHex(16),
		AppPassword:   RandomHex(16),
	}, nil
}

// Close stops the server and removes its work directory (and data directory
// when it is not persistent).
func (i *Instance) Close() error {
	if i == nil || i.pg == nil {
		return nil
	}
	return i.pg.Close()
}

// DSN builds a postgres URL for user/password on database db.
func (i *Instance) DSN(user, password, db string) string {
	u := url.URL{
		Scheme:   "postgres",
		User:     url.UserPassword(user, password),
		Host:     net.JoinHostPort(i.Host, strconv.FormatUint(uint64(i.Port), 10)),
		Path:     "/" + db,
		RawQuery: "sslmode=disable",
	}
	return u.String()
}

// SuperDSNFor is the superuser DSN for database db.
func (i *Instance) SuperDSNFor(db string) string { return i.DSN("postgres", i.superPassword, db) }

// OwnerDSN is the migration owner DSN for database db.
func (i *Instance) OwnerDSN(db string) string { return i.DSN(OwnerRole, i.OwnerPassword, db) }

// AppDSN is the restricted application role DSN for database db.
func (i *Instance) AppDSN(db string) string { return i.DSN(AppRole, i.AppPassword, db) }

// Bootstrap creates (or re-passwords) the owner and restricted app roles
// (ENV-PG-7, architecture §6.1). Idempotent.
func (i *Instance) Bootstrap(ctx context.Context) error {
	conn, err := pgx.Connect(ctx, i.SuperDSN)
	if err != nil {
		return fmt.Errorf("pgtest: connect as superuser: %w", err)
	}
	defer func() { _ = conn.Close(context.WithoutCancel(ctx)) }()
	roles := []struct{ name, password, attrs string }{
		{OwnerRole, i.OwnerPassword, "LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS"},
		{AppRole, i.AppPassword, "LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS"},
	}
	for _, r := range roles {
		var exists bool
		if err := conn.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = $1)", r.name).Scan(&exists); err != nil {
			return fmt.Errorf("pgtest: check role %s: %w", r.name, err)
		}
		verb := "CREATE"
		if exists {
			verb = "ALTER"
		}
		// Role names are constants and passwords are hex: no injection surface.
		stmt := fmt.Sprintf("%s ROLE %s %s PASSWORD %s", verb, pgx.Identifier{r.name}.Sanitize(), r.attrs, quoteLiteral(r.password))
		if _, err := conn.Exec(ctx, stmt); err != nil {
			return fmt.Errorf("pgtest: %s role %s: %w", strings.ToLower(verb), r.name, err)
		}
	}
	return nil
}

// CreateDatabase creates db owned by wallet_owner with UTF8 and C collation.
// template empty means template0.
func (i *Instance) CreateDatabase(ctx context.Context, db, template string) error {
	if template == "" {
		template = "template0"
	}
	conn, err := pgx.Connect(ctx, i.SuperDSN)
	if err != nil {
		return fmt.Errorf("pgtest: connect as superuser: %w", err)
	}
	defer func() { _ = conn.Close(context.WithoutCancel(ctx)) }()
	stmt := fmt.Sprintf("CREATE DATABASE %s OWNER %s TEMPLATE %s ENCODING 'UTF8' LC_COLLATE 'C' LC_CTYPE 'C'",
		pgx.Identifier{db}.Sanitize(), pgx.Identifier{OwnerRole}.Sanitize(), pgx.Identifier{template}.Sanitize())
	if _, err := conn.Exec(ctx, stmt); err != nil {
		return fmt.Errorf("pgtest: create database %s: %w", db, err)
	}
	return nil
}

// DropDatabase drops db WITH (FORCE). Refuses names without the _test suffix
// unless allowNonTest is set (devenv only).
func (i *Instance) DropDatabase(ctx context.Context, db string, allowNonTest bool) error {
	if !allowNonTest {
		if err := GuardTestName(db); err != nil {
			return err
		}
	}
	conn, err := pgx.Connect(ctx, i.SuperDSN)
	if err != nil {
		return fmt.Errorf("pgtest: connect as superuser: %w", err)
	}
	defer func() { _ = conn.Close(context.WithoutCancel(ctx)) }()
	if _, err := conn.Exec(ctx, "DROP DATABASE IF EXISTS "+pgx.Identifier{db}.Sanitize()+" WITH (FORCE)"); err != nil {
		return fmt.Errorf("pgtest: drop database %s: %w", db, err)
	}
	return nil
}

// GuardTestName enforces R-T-7: tests only touch databases named *_test.
func GuardTestName(db string) error {
	if !strings.HasSuffix(db, "_test") {
		return errors.New("pgtest: refusing to use database " + strconvQuote(db) + ": name must end in _test")
	}
	return nil
}

// RandomHex returns 2n random hex characters.
func RandomHex(n int) string {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return hex.EncodeToString(b)
}

func quoteLiteral(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }

func strconvQuote(s string) string { return strconv.Quote(s) }
