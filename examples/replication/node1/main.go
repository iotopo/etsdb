// Command node1 starts the initial primary and writes demo samples while serving.
package main

import (
	"github.com/iotopo/etsdb/examples/replication/internal/demo"
	"github.com/iotopo/etsdb/replication"
)

func main() {
	demo.Main(demo.Config{
		NodeID: "node1", InitialRole: replication.RolePrimary,
		Data: "./data/replication/node1", Listen: "127.0.0.1:8080",
		AdvertiseURL: "http://127.0.0.1:8080",
	})
}
