package etsdb_test

import (
	"context"

	"github.com/iotopo/etsdb"
)

type externalDatabase struct {
	etsdb.Database
	owner etsdb.Store
}

func (d *externalDatabase) Close(ctx context.Context) error { return d.owner.Close(ctx) }
func openExternalDatabase(path string, o etsdb.DatabaseOptions, opts etsdb.Options) (*externalDatabase, error) {
	s, e := etsdb.OpenOrCreate(path, opts)
	if e != nil {
		return nil, e
	}
	d, e := s.CreateDatabaseIfNotExist(context.Background(), "test", o)
	if e != nil {
		_ = s.Close(context.Background())
		return nil, e
	}
	return &externalDatabase{d, s}, nil
}
