CREATE TABLE IF NOT EXISTS agent_runs (
  run_id uuid PRIMARY KEY,
  tenant_id text NOT NULL,
  idempotency_key text NOT NULL,
  request_hash text NOT NULL,
  status text NOT NULL CHECK (status IN ('QUEUED','RUNNING','SUCCEEDED','FAILED')),
  request_json jsonb NOT NULL,
  final_answer text NOT NULL DEFAULT '',
  completed_turns integer NOT NULL DEFAULT 0,
  total_tokens bigint NOT NULL DEFAULT 0,
  created_at timestamptz NOT NULL DEFAULT now(),
  updated_at timestamptz NOT NULL DEFAULT now(),
  error_msg text NOT NULL DEFAULT '',
  fence bigint NOT NULL DEFAULT 0,
  lease_until timestamptz,
  dispatched_at timestamptz,
  dlq_sent_at timestamptz,
  UNIQUE (tenant_id,idempotency_key)
);
CREATE INDEX IF NOT EXISTS agent_runnable ON agent_runs (updated_at) WHERE status IN ('QUEUED','RUNNING');
CREATE INDEX IF NOT EXISTS agent_dead_unsent ON agent_runs (updated_at) WHERE status='FAILED' AND dlq_sent_at IS NULL;
CREATE TABLE IF NOT EXISTS agent_steps (
  run_id uuid NOT NULL REFERENCES agent_runs(run_id),
  step_idx integer NOT NULL,
  step_type text NOT NULL CHECK (step_type IN ('llm','tool')),
  tool_call_id text UNIQUE,
  args_hash text,
  output_json jsonb NOT NULL,
  latency_ms bigint NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (run_id,step_idx)
);
CREATE TABLE IF NOT EXISTS tool_audit (
  call_id text PRIMARY KEY,
  tool_name text NOT NULL,
  args_hash text NOT NULL,
  output_json jsonb NOT NULL,
  request_count integer NOT NULL DEFAULT 1,
  created_at timestamptz NOT NULL DEFAULT now()
);

