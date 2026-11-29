package main

import (
	"fmt"

	gonats "github.com/nats-io/nats.go"
)

// natsSecurity configures private CA trust and optional file-backed NKey
// authentication. Empty paths leave the connection unchanged.
func natsSecurity(caFile, seedFile string) gonats.Option {
	return func(opts *gonats.Options) error {
		if caFile != "" {
			if err := gonats.RootCAs(caFile)(opts); err != nil {
				return err
			}
		}
		if seedFile == "" {
			return nil
		}
		nkey, err := gonats.NkeyOptionFromSeed(seedFile)
		if err != nil {
			return fmt.Errorf("configure NATS NKey: %w", err)
		}
		if err := nkey(opts); err != nil {
			return err
		}
		opts.Secure = true
		return nil
	}
}
