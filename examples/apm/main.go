package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/iotopo/etsdb"
)

func main() {
	ctx := context.Background()
	engine, e := etsdb.OpenOrCreate("./apm-data", etsdb.Options{})
	if e != nil {
		log.Fatal(e)
	}
	defer engine.Close(ctx)
	db, e := engine.CreateDatabaseIfNotExist(ctx, "apm", etsdb.DatabaseOptions{})
	if e != nil {
		log.Fatal(e)
	}
	if e = db.Write(context.Background(), "requests", map[string]string{"service": "api"}, time.Now(), map[string]any{"duration_ms": 12.5, "status": 200, "success": true}); e != nil {
		log.Fatal(e)
	}
	result, e := db.Query(ctx, &etsdb.Query{Table: "requests", Reverse: true, Limit: 5})
	if e != nil {
		log.Fatal(e)
	}
	for series, e := range result.Series {
		if e != nil {
			log.Fatal(e)
		}
		fmt.Println(series.Tags, series.Columns)
		for row, e := range series.Rows {
			if e != nil {
				log.Fatal(e)
			}
			for _, v := range row {
				fmt.Printf("%v ", v.ToValue())
			}
			fmt.Println()
		}
	}
}
