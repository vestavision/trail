package startup

import (
	"context"
	"errors"
	"testing"
)

type fakeMigrator struct {
	calls int
	err   error
}

func (f *fakeMigrator) Migrate(context.Context) error { f.calls++; return f.err }

func TestRuntimeNeverRunsMigrationsByDefault(t *testing.T) {
	t.Setenv("TRAIL_RUN_MIGRATIONS", "")
	t.Setenv("TRAIL_MIGRATE_ONLY", "")
	store := &fakeMigrator{}
	if err := Migrate(context.Background(), store); err != nil {
		t.Fatal(err)
	}
	if store.calls != 0 {
		t.Fatal("runtime attempted DDL")
	}
}
func TestExplicitMigrationJobRunsAndPropagatesFailure(t *testing.T) {
	t.Setenv("TRAIL_RUN_MIGRATIONS", "true")
	t.Setenv("TRAIL_MIGRATE_ONLY", "true")
	mode, err := ReadMode()
	if err != nil || !mode.MigrationOnly {
		t.Fatalf("migration mode: %v", err)
	}
	want := errors.New("migration failed")
	store := &fakeMigrator{err: want}
	if err := Migrate(context.Background(), store); !errors.Is(err, want) {
		t.Fatalf("got %v", err)
	}
	if store.calls != 1 {
		t.Fatal("explicit job did not run exactly one migration")
	}
}
func TestMigrationOnlyRequiresExplicitAuthorization(t *testing.T) {
	t.Setenv("TRAIL_RUN_MIGRATIONS", "false")
	t.Setenv("TRAIL_MIGRATE_ONLY", "true")
	store := &fakeMigrator{}
	if err := Migrate(context.Background(), store); err == nil {
		t.Fatal("accepted migration-only without opt-in")
	}
	if store.calls != 0 {
		t.Fatal("invalid mode attempted DDL")
	}
}
func TestInvalidFlagsDoNotEchoValues(t *testing.T) {
	t.Setenv("TRAIL_RUN_MIGRATIONS", "invalid-private-value")
	t.Setenv("TRAIL_MIGRATE_ONLY", "")
	_, err := ReadMode()
	if err == nil || err.Error() != "invalid boolean configuration: TRAIL_RUN_MIGRATIONS" {
		t.Fatalf("unsafe error: %v", err)
	}
}
