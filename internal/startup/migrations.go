// Package startup separates runtime database access from explicit migration jobs.
package startup

import (
	"context"
	"errors"
	"os"
	"strconv"
)

type Mode struct {
	RunMigrations bool
	MigrationOnly bool
}

// ReadMode defaults all schema changes off. Invalid flags never echo values.
func ReadMode() (Mode, error) {
	read := func(name string) (bool, error) {
		v := os.Getenv(name)
		if v == "" {
			return false, nil
		}
		b, err := strconv.ParseBool(v)
		if err != nil {
			return false, errors.New("invalid boolean configuration: " + name)
		}
		return b, nil
	}
	run, err := read("TRAIL_RUN_MIGRATIONS")
	if err != nil {
		return Mode{}, err
	}
	only, err := read("TRAIL_MIGRATE_ONLY")
	if err != nil {
		return Mode{}, err
	}
	if only && !run {
		return Mode{}, errors.New("TRAIL_MIGRATE_ONLY requires TRAIL_RUN_MIGRATIONS=true")
	}
	return Mode{RunMigrations: run, MigrationOnly: only}, nil
}

type Migrator interface{ Migrate(context.Context) error }

// Migrate performs DDL only when the operator explicitly enables it.
func Migrate(ctx context.Context, store Migrator) error {
	mode, err := ReadMode()
	if err != nil {
		return err
	}
	if !mode.RunMigrations {
		return nil
	}
	return store.Migrate(ctx)
}
