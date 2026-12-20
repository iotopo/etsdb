// Command node2 starts a replica and requests a planned switch after syncing.
package main

import (
	"time"

	"github.com/iotopo/etsdb/examples/replication/internal/demo"
	"github.com/iotopo/etsdb/replication"
)

func main() {
	demo.Main(demo.Config{
		NodeID: "node2", InitialRole: replication.RoleReplica,
		Data: "./data/replication/node2", Listen: "127.0.0.1:8081",
		AdvertiseURL: "http://127.0.0.1:8081", PrimaryURL: "http://127.0.0.1:8080",
		SwitchAfter: 30 * time.Second,
	})
}
