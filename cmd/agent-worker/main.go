package main

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"prefixmesh/internal/agent"
	"prefixmesh/internal/config"
)

func main() {
	cfg, e := config.Load()
	if e != nil {
		log.Fatal(e)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	db, e := pgxpool.New(ctx, cfg.Database)
	if e != nil {
		log.Fatal(e)
	}
	defer db.Close()
	client := redis.NewClient(&redis.Options{Addr: cfg.Redis, ContextTimeoutEnabled: true})
	defer client.Close()
	gateway := os.Getenv("PREFIXMESH_GATEWAY_URL")
	if gateway == "" {
		gateway = "http://" + cfg.Listen
	}
	store := agent.Store{DB: db}
	worker := agent.Worker{Store: store, Redis: client, Client: &http.Client{Timeout: cfg.UpstreamTimeout + time.Second}, Gateway: gateway, ToolURL: cfg.ToolURL}
	var wg sync.WaitGroup
	wg.Go(func() { agent.Reconcile(ctx, store, client) })
	instance := agent.ID()
	for i := range 4 {
		wg.Go(func() { worker.Serve(ctx, fmt.Sprintf("%s-%d", instance, i)) })
	}
	wg.Wait()
}
