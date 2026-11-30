package agent

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/redis/go-redis/v9"
)

var publishOnce = redis.NewScript(`
if redis.call('EXISTS',KEYS[2]) == 1 then return 0 end
local id = redis.call('XADD',KEYS[1],'*','run_id',ARGV[1],'error',ARGV[2])
redis.call('SET',KEYS[2],1,'PX',ARGV[3])
return id
`)

func Publish(ctx context.Context, redisClient *redis.Client, id string) error {
	return publishOnce.Run(ctx, redisClient, []string{Stream, Stream + ":dispatch:" + id}, id, "", 10000).Err()
}

func Reconcile(ctx context.Context, store Store, client *redis.Client) {
	timer := time.NewTicker(time.Second)
	defer timer.Stop()
	for {
		if err := reconcile(ctx, store, client); err != nil && ctx.Err() == nil {
			slog.Warn("reconcile agent runs", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
	}
}

func reconcile(ctx context.Context, store Store, client *redis.Client) error {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	rows, e := store.DB.Query(ctx, `SELECT run_id,status,error_msg FROM agent_runs WHERE
 (status='QUEUED' OR (status='RUNNING' AND lease_until<=now()))
 AND (dispatched_at IS NULL OR dispatched_at<now()-interval '12 seconds')
 OR (status='FAILED' AND dlq_sent_at IS NULL)
 ORDER BY updated_at LIMIT 128`)
	if e != nil {
		return e
	}
	type candidate struct{ id, status, reason string }
	var items []candidate
	for rows.Next() {
		var item candidate
		if e = rows.Scan(&item.id, &item.status, &item.reason); e != nil {
			rows.Close()
			return e
		}
		items = append(items, item)
	}
	rows.Close()
	if e = rows.Err(); e != nil {
		return e
	}
	var problems []error
	for _, item := range items {
		if item.status == "FAILED" {
			e = publishOnce.Run(ctx, client, []string{DLQ, DLQ + ":" + item.id}, item.id, item.reason, 604800000).Err()
			if e == nil {
				_, e = store.DB.Exec(ctx, "UPDATE agent_runs SET dlq_sent_at=now() WHERE run_id=$1", item.id)
			}
		} else {
			e = Publish(ctx, client, item.id)
			if e == nil {
				_, e = store.DB.Exec(ctx, "UPDATE agent_runs SET dispatched_at=now() WHERE run_id=$1", item.id)
			}
		}
		if e != nil {
			problems = append(problems, e)
		}
	}
	return errors.Join(problems...)
}
