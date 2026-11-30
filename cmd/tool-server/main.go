package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"prefixmesh/internal/agent"
	"prefixmesh/internal/config"
)

type fault struct {
	DelayMS       int  `json:"delay_ms"`
	AfterCommitMS int  `json:"after_commit_ms"`
	Fail          bool `json:"fail"`
}
type service struct {
	db    *pgxpool.Pool
	fault atomic.Pointer[fault]
}

func main() {
	cfg, e := config.Load()
	if e != nil {
		log.Fatal(e)
	}
	endpoint, e := url.Parse(cfg.ToolURL)
	if e != nil || endpoint.Host == "" {
		log.Fatal("invalid tool endpoint")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	db, e := pgxpool.New(ctx, cfg.Database)
	if e != nil {
		log.Fatal(e)
	}
	defer db.Close()
	s := service{db: db}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		if db.Ping(r.Context()) != nil {
			http.Error(w, "database unavailable", 503)
		}
	})
	mux.HandleFunc("POST /tool", s.call)
	mux.HandleFunc("POST /admin/fault", s.inject)
	server := &http.Server{Addr: endpoint.Host, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		<-ctx.Done()
		span, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = server.Shutdown(span)
	}()
	if e = server.ListenAndServe(); !errors.Is(e, http.ErrServerClosed) {
		log.Fatal(e)
	}
}

func (s *service) inject(w http.ResponseWriter, r *http.Request) {
	host, _, _ := net.SplitHostPort(r.RemoteAddr)
	if !net.ParseIP(host).IsLoopback() {
		http.Error(w, "loopback only", 403)
		return
	}
	var f fault
	if !readJSON(w, r, &f) || f.DelayMS < 0 || f.DelayMS > 60000 || f.AfterCommitMS < 0 || f.AfterCommitMS > 60000 {
		http.Error(w, "invalid fault", 400)
		return
	}
	s.fault.Store(&f)
	w.WriteHeader(204)
}

func readJSON(w http.ResponseWriter, r *http.Request, value any) bool {
	d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	d.DisallowUnknownFields()
	return d.Decode(value) == nil && d.Decode(new(any)) == io.EOF
}

func delay(ctx context.Context, ms int) bool {
	if ms == 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(time.Duration(ms) * time.Millisecond)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func (s *service) call(w http.ResponseWriter, r *http.Request) {
	id := r.Header.Get("X-Tool-Call-ID")
	var in struct {
		Name string            `json:"name"`
		Args map[string]string `json:"arguments"`
	}
	if id == "" || len(id) > 256 || !readJSON(w, r, &in) || !valid(in.Name, in.Args) {
		http.Error(w, "invalid tool call", 400)
		return
	}
	f := s.fault.Load()
	if f != nil {
		if !delay(r.Context(), f.DelayMS) {
			return
		}
		if f.Fail {
			http.Error(w, "configured tool fault", 500)
			return
		}
	}
	args, _ := json.Marshal(in.Args)
	result, created, e := s.effect(r.Context(), id, in.Name, agent.Digest(args), in.Args)
	if e != nil {
		if errors.Is(e, agent.ErrConflict) {
			http.Error(w, "tool ID conflict", 409)
		} else {
			slog.Error("tool transaction failed", "call_id", id, "error", e)
			http.Error(w, "tool transaction failed", 503)
		}
		return
	}
	if created {
		slog.Info("tool executed", "call_id", id, "tool", in.Name)
	}
	if f != nil && created && !delay(r.Context(), f.AfterCommitMS) {
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(result)
}

func valid(name string, args map[string]string) bool {
	switch name {
	case "doc_lookup":
		return len(args) == 1 && args["topic"] != ""
	case "sql_readonly_query":
		return len(args) == 2 && args["id"] != "" && (args["dataset"] == "orders" || args["dataset"] == "metrics")
	case "policy_check":
		return len(args) == 1 && args["operation"] != ""
	default:
		return false
	}
}

func (s *service) effect(ctx context.Context, id, name, hash string, args map[string]string) ([]byte, bool, error) {
	tx, e := s.db.Begin(ctx)
	if e != nil {
		return nil, false, e
	}
	defer tx.Rollback(ctx)
	tag, e := tx.Exec(ctx, `INSERT INTO tool_audit(call_id,tool_name,args_hash,output_json) VALUES($1,$2,$3,'null')
 ON CONFLICT(call_id) DO NOTHING`, id, name, hash)
	if e != nil {
		return nil, false, e
	}
	created := tag.RowsAffected() == 1
	var result []byte
	if created {
		result, e = business(ctx, tx, name, args)
		if e == nil {
			_, e = tx.Exec(ctx, "UPDATE tool_audit SET output_json=$2 WHERE call_id=$1", id, result)
		}
	} else {
		e = tx.QueryRow(ctx, `UPDATE tool_audit SET request_count=request_count+1
   WHERE call_id=$1 AND tool_name=$2 AND args_hash=$3 RETURNING output_json`, id, name, hash).Scan(&result)
		if errors.Is(e, pgx.ErrNoRows) {
			e = agent.ErrConflict
		}
	}
	if e != nil {
		return nil, false, e
	}
	return result, created, tx.Commit(ctx)
}

func business(ctx context.Context, tx pgx.Tx, name string, args map[string]string) ([]byte, error) {
	result := map[string]any{}
	switch name {
	case "doc_lookup":
		docs := map[string]string{"prefixmesh": "PrefixMesh routes requests using cached prefix locality and replica load.", "redis": "Redis Streams keep unacknowledged group messages pending until recovery.", "postgres": "PostgreSQL transactions commit related state changes atomically."}
		text, found := docs[strings.ToLower(args["topic"])]
		result = map[string]any{"topic": args["topic"], "found": found, "document": text}
	case "sql_readonly_query":
		var value string
		e := tx.QueryRow(ctx, `SELECT value FROM (VALUES ('orders','A100','shipped'),('orders','B200','pending'),
    ('metrics','availability','99.95'),('metrics','p99_ms','220')) AS fixtures(dataset,id,value)
   WHERE dataset=$1 AND id=$2`, args["dataset"], args["id"]).Scan(&value)
		if e != nil && !errors.Is(e, pgx.ErrNoRows) {
			return nil, e
		}
		result = map[string]any{"dataset": args["dataset"], "id": args["id"], "found": e == nil, "value": value}
	case "policy_check":
		op := args["operation"]
		result = map[string]any{"operation": op, "allowed": op == "read" || op == "preview"}
	}
	return json.Marshal(result)
}
