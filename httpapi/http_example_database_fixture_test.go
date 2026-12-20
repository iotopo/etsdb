package httpapi

import (
	"context"

	"github.com/iotopo/etsdb"
)

type exampleDatabase struct {
	etsdb.Database
	owner etsdb.Store
}

func (d *exampleDatabase) Close(ctx context.Context) error { return d.owner.Close(ctx) }
func createExampleDatabase(path string, o etsdb.DatabaseOptions, opts etsdb.Options) (*exampleDatabase, error) {
	s, e := etsdb.Create(path, opts)
	if e != nil {
		return nil, e
	}
	d, e := s.CreateDatabase(context.Background(), "test", o)
	if e != nil {
		_ = s.Close(context.Background())
		return nil, e
	}
	return &exampleDatabase{d, s}, nil
}
