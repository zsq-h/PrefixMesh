package agent

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const Stream = "prefixmesh:agent:runs"
const DLQ = "prefixmesh:agent:dlq"
const Group = "workers"

var ErrConflict = errors.New("idempotency key reused with different request")
var ErrFence = errors.New("agent lease lost")

type Store struct{ DB *pgxpool.Pool }

type Run struct {
	ID     string `json:"run_id"`
	Status string `json:"status"`
	Answer string `json:"final_answer,omitempty"`
	Turns  int    `json:"completed_turns"`
	Tokens int64  `json:"total_tokens"`
	Error  string `json:"error_msg,omitempty"`
}

func Digest(b []byte) string { h := sha256.Sum256(b); return hex.EncodeToString(h[:]) }
func ID() string {
	var b [16]byte
	rand.Read(b[:])
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	h := hex.EncodeToString(b[:])
	return h[:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:]
}

func (s Store) Create(ctx context.Context, tenant, key string, body []byte) (string, error) {
	id, hash := ID(), Digest(body)
	e := s.DB.QueryRow(ctx, `INSERT INTO agent_runs(run_id,tenant_id,idempotency_key,request_hash,status,request_json)
 VALUES($1,$2,$3,$4,'QUEUED',$5) ON CONFLICT(tenant_id,idempotency_key) DO NOTHING RETURNING run_id`, id, tenant, key, hash, body).Scan(&id)
	if !errors.Is(e, pgx.ErrNoRows) {
		return id, e
	}
	var existing string
	e = s.DB.QueryRow(ctx, "SELECT run_id,request_hash FROM agent_runs WHERE tenant_id=$1 AND idempotency_key=$2", tenant, key).Scan(&id, &existing)
	if e == nil && existing != hash {
		return "", ErrConflict
	}
	return id, e
}

func (s Store) Get(ctx context.Context, tenant, id string) (Run, error) {
	var r Run
	e := s.DB.QueryRow(ctx, `SELECT run_id,status,final_answer,completed_turns,total_tokens,error_msg
 FROM agent_runs WHERE run_id=$1 AND tenant_id=$2`, id, tenant).Scan(&r.ID, &r.Status, &r.Answer, &r.Turns, &r.Tokens, &r.Error)
	return r, e
}

func (s Store) Claim(ctx context.Context, id string) (int64, string, []byte, error) {
	var fence int64
	var tenant string
	var raw []byte
	e := s.DB.QueryRow(ctx, `UPDATE agent_runs SET fence=fence+1,status='RUNNING',
 lease_until=now()+interval '8 seconds',updated_at=now() WHERE run_id=$1 AND
 (status='QUEUED' OR (status='RUNNING' AND lease_until<=now()))
 RETURNING fence,tenant_id,request_json`, id).Scan(&fence, &tenant, &raw)
	return fence, tenant, raw, e
}

func (s Store) Renew(ctx context.Context, id string, fence int64) error {
	tag, e := s.DB.Exec(ctx, `UPDATE agent_runs SET lease_until=now()+interval '8 seconds'
 WHERE run_id=$1 AND fence=$2 AND status='RUNNING' AND lease_until>now()`, id, fence)
	if e == nil && tag.RowsAffected() != 1 {
		return ErrFence
	}
	return e
}

type Step struct {
	Index                  int
	Kind, CallID, ArgsHash string
	Output                 json.RawMessage
}

func (s Store) Steps(ctx context.Context, id string) ([]Step, error) {
	rows, e := s.DB.Query(ctx, `SELECT step_idx,step_type,coalesce(tool_call_id,''),coalesce(args_hash,''),output_json
 FROM agent_steps WHERE run_id=$1 ORDER BY step_idx`, id)
	if e != nil {
		return nil, e
	}
	defer rows.Close()
	var steps []Step
	for rows.Next() {
		var step Step
		if e = rows.Scan(&step.Index, &step.Kind, &step.CallID, &step.ArgsHash, &step.Output); e != nil {
			return nil, e
		}
		steps = append(steps, step)
	}
	return steps, rows.Err()
}

func (s Store) Commit(ctx context.Context, id string, fence int64, step Step, latency int64, tokens int, done *string) error {
	tx, e := s.DB.Begin(ctx)
	if e != nil {
		return e
	}
	defer tx.Rollback(ctx)
	tag, e := tx.Exec(ctx, `UPDATE agent_runs SET completed_turns=completed_turns+$3,total_tokens=total_tokens+$4,
  updated_at=now(), final_answer=coalesce($5::text,final_answer),
  status=CASE WHEN $5::text IS NULL THEN 'RUNNING' ELSE 'SUCCEEDED' END
 WHERE run_id=$1 AND fence=$2 AND status='RUNNING' AND lease_until>now()`,
		id, fence, map[bool]int{true: 1}[step.Kind == "llm"], tokens, done)
	if e != nil {
		return e
	}
	if tag.RowsAffected() != 1 {
		return ErrFence
	}
	_, e = tx.Exec(ctx, `INSERT INTO agent_steps(run_id,step_idx,step_type,tool_call_id,args_hash,output_json,latency_ms)
 VALUES($1,$2,$3,nullif($4,''),nullif($5,''),$6,$7)`, id, step.Index, step.Kind, step.CallID, step.ArgsHash, step.Output, latency)
	if e != nil {
		return e
	}
	return tx.Commit(ctx)
}

func (s Store) Fail(ctx context.Context, id string, fence int64, reason string) error {
	tag, e := s.DB.Exec(ctx, `UPDATE agent_runs SET status='FAILED',error_msg=$3,updated_at=now()
 WHERE run_id=$1 AND fence=$2 AND status='RUNNING' AND lease_until>now()`, id, fence, reason)
	if e == nil && tag.RowsAffected() != 1 {
		return ErrFence
	}
	return e
}
