package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/vestavision/trail/archive"
	"github.com/vestavision/trail/explorerapi"
	"github.com/vestavision/trail/internal/envfile"
	"github.com/vestavision/trail/internal/startup"
	"github.com/vestavision/trail/payload"
	"github.com/vestavision/trail/payload/filesystem"
	trails3 "github.com/vestavision/trail/payload/s3"
	"github.com/vestavision/trail/storage"
	trailch "github.com/vestavision/trail/storage/clickhouse"
	trailpg "github.com/vestavision/trail/storage/postgres"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx); err != nil && !errors.Is(err, context.Canceled) {
		_, _ = fmt.Fprintln(os.Stderr, "trail-explorer-api:", err)
		os.Exit(1)
	}
}
func run(ctx context.Context) error {
	mode, err := startup.ReadMode()
	if err != nil {
		return err
	}
	store, err := openStore(ctx)
	if err != nil {
		return err
	}
	defer store.Close()
	if mode.MigrationOnly {
		return nil
	}
	payloads := map[string]payload.Store{}
	if root := envfile.Get("TRAIL_PAYLOAD_FILESYSTEM_ROOT"); root != "" {
		fs, err := filesystem.New(root)
		if err != nil {
			return err
		}
		payloads["filesystem"] = fs
	}
	if endpoint := envfile.Get("TRAIL_PAYLOAD_S3_ENDPOINT"); endpoint != "" {
		s3, err := trails3.Open(trails3.Config{Endpoint: endpoint, AccessKey: envfile.Get("TRAIL_PAYLOAD_S3_ACCESS_KEY"), SecretKey: envfile.Get("TRAIL_PAYLOAD_S3_SECRET_KEY"), Bucket: env("TRAIL_PAYLOAD_S3_BUCKET", "trail-payloads"), Region: envfile.Get("TRAIL_PAYLOAD_S3_REGION"), Secure: envBool("TRAIL_PAYLOAD_S3_SECURE", false), PathStyle: envBool("TRAIL_PAYLOAD_S3_PATH_STYLE", true), Name: "s3"})
		if err != nil {
			return err
		}
		if envBool("TRAIL_PAYLOAD_S3_ENSURE_BUCKET", false) {
			if err := s3.EnsureBucket(ctx); err != nil {
				return err
			}
		}
		payloads["s3"] = s3
	}
	var archiveStore payload.Store
	if envfile.Get("TRAIL_ARCHIVE_STORE") != "" {
		archiveStore, err = openArchiveStore()
		if err != nil {
			return err
		}
	}
	handler, err := explorerapi.New(explorerapi.Config{Store: store, PayloadStores: payloads, MaxPayloadBytes: int64(envInt("TRAIL_EXPLORER_MAX_PAYLOAD_BYTES", 1<<20)), AllowedOrigins: split(envfile.Get("TRAIL_EXPLORER_ALLOWED_ORIGINS")), ArchiveCatalog: store, ArchiveStore: archiveStore, ArchiveRestore: store, EnableRestore: envBool("TRAIL_EXPLORER_ENABLE_ARCHIVE_RESTORE", false)})
	if err != nil {
		return err
	}
	server := &http.Server{Addr: env("TRAIL_EXPLORER_ADDR", ":8080"), Handler: handler, ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 15 * time.Second, WriteTimeout: 30 * time.Second, IdleTimeout: 60 * time.Second}
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = server.Shutdown(shutdown)
	}()
	err = server.ListenAndServe()
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}
func openStore(ctx context.Context) (interface {
	storage.ExplorerStore
	archive.Catalog
	archive.RestoreStore
	Close() error
}, error) {
	switch env("TRAIL_STORE", "clickhouse") {
	case "clickhouse":
		s, e := trailch.Open(trailch.Config{Addresses: []string{env("TRAIL_CLICKHOUSE_ADDR", "127.0.0.1:9000")}, Database: env("TRAIL_CLICKHOUSE_DATABASE", "default"), Username: env("TRAIL_CLICKHOUSE_USERNAME", "default"), Password: envfile.Get("TRAIL_CLICKHOUSE_PASSWORD")})
		if e != nil {
			return nil, e
		}
		if e = startup.Migrate(ctx, s); e != nil {
			_ = s.Close()
			return nil, e
		}
		return s, nil
	case "postgres":
		s, e := trailpg.Open(ctx, trailpg.Config{URL: env("TRAIL_POSTGRES_URL", "postgres://trail:trail@127.0.0.1:5432/trail?sslmode=disable"), MaxConnections: int32(envInt("TRAIL_POSTGRES_MAX_CONNECTIONS", 8))})
		if e != nil {
			return nil, e
		}
		if e = startup.Migrate(ctx, s); e != nil {
			_ = s.Close()
			return nil, e
		}
		return s, nil
	default:
		return nil, fmt.Errorf("unknown TRAIL_STORE")
	}
}

func openArchiveStore() (payload.Store, error) {
	switch env("TRAIL_ARCHIVE_STORE", "filesystem") {
	case "filesystem":
		root := envfile.Get("TRAIL_ARCHIVE_FILESYSTEM_ROOT")
		if root == "" {
			return nil, errors.New("TRAIL_ARCHIVE_FILESYSTEM_ROOT is required")
		}
		return filesystem.New(root)
	case "s3":
		endpoint := envfile.Get("TRAIL_ARCHIVE_S3_ENDPOINT")
		if endpoint == "" {
			return nil, errors.New("TRAIL_ARCHIVE_S3_ENDPOINT is required")
		}
		return trails3.Open(trails3.Config{Endpoint: endpoint, AccessKey: envfile.Get("TRAIL_ARCHIVE_S3_ACCESS_KEY"), SecretKey: envfile.Get("TRAIL_ARCHIVE_S3_SECRET_KEY"), Bucket: env("TRAIL_ARCHIVE_S3_BUCKET", "trail-archives"), Region: envfile.Get("TRAIL_ARCHIVE_S3_REGION"), Prefix: env("TRAIL_ARCHIVE_S3_PREFIX", "archives"), Secure: envBool("TRAIL_ARCHIVE_S3_SECURE", false), PathStyle: envBool("TRAIL_ARCHIVE_S3_PATH_STYLE", true), Name: "archive-s3"})
	default:
		return nil, errors.New("unknown TRAIL_ARCHIVE_STORE")
	}
}
func env(k, v string) string {
	if x := envfile.Get(k); x != "" {
		return x
	}
	return v
}
func envInt(k string, v int) int {
	x, e := strconv.Atoi(envfile.Get(k))
	if e != nil || x <= 0 {
		return v
	}
	return x
}
func envBool(k string, v bool) bool {
	x := envfile.Get(k)
	if x == "" {
		return v
	}
	parsed, e := strconv.ParseBool(x)
	if e != nil {
		return v
	}
	return parsed
}
func split(v string) []string {
	var out []string
	for _, x := range strings.Split(v, ",") {
		if x = strings.TrimSpace(x); x != "" {
			out = append(out, x)
		}
	}
	return out
}
