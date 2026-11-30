import argparse
import gzip
import json
import math
import random
import re
import statistics
from collections import Counter
from pathlib import Path

SEED = 20261127
TOOL = [{
    "type": "function",
    "function": {
        "name": "policy_check", "description": "Check an operation against the tenant policy.",
        "parameters": {"type": "object", "properties": {"operation": {"type": "string"}},
                       "required": ["operation"], "additionalProperties": False},
    },
}]
SYSTEM_TOPICS = ("billing", "inventory", "audit", "authentication", "observability", "storage", "routing",
                 "releases", "analytics", "notifications", "reconciliation", "support")
SUBSYSTEMS = ("worker", "replica", "scheduler", "watchdog", "indexer", "migrator", "collector", "controller",
              "reconciler", "dispatcher", "connector", "archiver", "validator")
ACTIONS = ("read", "backfill", "verify", "refresh", "replicate", "compact", "retry", "reconcile",
           "flush", "merge", "invalidate", "rotate", "debounce")
STATES = ("pending", "complete", "rejected", "queued", "running", "expired", "stale", "retired", "active")
PATTERNS = (
    "The {subsystem} started to {action} partition {partition} when the manifest was {state}. "
    "Compare the observed sequence {sequence} with the expected commit marker before releasing the lease.",
    "Review entry {sequence} in partition {partition}. The {subsystem} can {action} only when the current state is "
    "{state} and the dependency watermark has advanced.",
    "Incident {sequence} is linked to a {state} partition {partition}. Before the {subsystem} attempts to {action}, "
    "capture a sample from the owner and check the retry budget.",
    "For partition {partition}, inspect the {subsystem} trace at decision {sequence}. It attempted to {action} "
    "after previous validation reported the snapshot as {state}.",
)


def block(rng, namespace, count):
    return " ".join(rng.choice(PATTERNS).format(
        subsystem=rng.choice(SUBSYSTEMS), action=rng.choice(ACTIONS), state=rng.choice(STATES),
        partition=rng.randrange(1, 8192), sequence=f"{namespace}-{rng.randrange(1, 9999999)}",
    ) for _ in range(count))


def sized(rng, namespace, target, tokens):
    parts = block(rng, namespace, max(10, math.ceil(target / 22))).split()
    if tokens(" ".join(parts)) < target:
        parts += block(rng, namespace, 80).split()
    low, high = 0, len(parts)
    while low + 1 < high:
        middle = (low + high) // 2
        if tokens(" ".join(parts[:middle])) < target:
            low = middle
        else:
            high = middle
    return " ".join(parts[:high])


def make_workloads(tokens, text_mode, seed):
    rng = random.Random(seed)
    systems = [sized(rng, domain, rng.randint(1030, 1200), tokens) for domain in SYSTEM_TOPICS]
    sessions = []
    unique_tokens = sum(tokens(system) for system in systems)
    lengths = []
    cumulative = [0.0] * 4
    for session in range(320):
        tenant = session % 12
        messages = [{"role": "system", "content": systems[tenant]}]
        # Four synthetic support turns with increments ranging from a short follow-up to an incident attachment.
        weights = rng.choices([190, 300, 420, 560, 740], weights=[9, 19, 30, 23, 19], k=3)
        goal = rng.randint(3870, 4140)
        user_targets = [goal - tokens(systems[tenant]) - sum(weights) - 3 * 125, *weights]
        requests = []
        session_tokens = 0
        for turn, target in enumerate(user_targets):
            snippet = sized(rng, f"case{session}-turn{turn}", target, tokens)
            question = (
                "Identify which checkpoint needs review. " if turn == 0
                else rng.choice(("What does the new trace imply? ", "Which check should I run next? ",
                                 "Revise the investigation with this evidence. "))
            )
            user = question + snippet
            messages.append({"role": "user", "content": user})
            session_tokens += tokens(user)
            cumulative[turn] += rng.expovariate(1)
            requests.append({"id": f"A-{session:03}-{turn}", "cluster": str(session), "turn": turn,
                             "offset": cumulative[turn], "tenant": f"tenant-{tenant:02}", "affinity": f"session-{session:03}",
                             "messages": messages.copy(), "tools": TOOL})
            if turn < 3:
                answer = sized(rng, f"response{session}-{turn}", 125, tokens)
                messages.append({"role": "assistant", "content": answer})
                session_tokens += tokens(answer)
        unique_tokens += session_tokens
        lengths.append(sum(tokens(message["content"]) for message in messages))
        sessions.extend(requests)
    docs = [sized(rng, f"doc{doc}", rng.randint(2070, 4050), tokens) for doc in range(20)]
    request_count = 480
    dominant = request_count * 4 // 5
    tail_size = request_count - dominant
    weights = [rank ** -1.2 for rank in range(1, len(docs))]
    total_weight = sum(weights)
    # Round the Zipf quotas while preserving the exact 80/20 split in a finite trace.
    quotas = [tail_size * weight / total_weight for weight in weights]
    tail_counts = [math.floor(quota) for quota in quotas]
    residual = sorted(range(len(quotas)), key=lambda i: quotas[i] - tail_counts[i], reverse=True)
    for i in residual[:tail_size - sum(tail_counts)]:
        tail_counts[i] += 1
    order = [0] * dominant + [doc for doc, count in enumerate(tail_counts, 1) for _ in range(count)]
    rng.shuffle(order)
    spikes = []
    cumulative = 0.0
    for i, doc in enumerate(order):
        cumulative += rng.expovariate(1) * (0.30 if (i // 32) % 2 == 0 else 1.0)
        spikes.append({"id": f"B-{i:04d}", "cluster": str(doc), "burst": i // 32, "offset": cumulative,
                       "tenant": "rag-workload", "affinity": f"document-{doc:02}",
                       "messages": [{"role": "system", "content": docs[doc]},
                                    {"role": "user", "content": f"Case {i}. Summarize two prerequisites in the document."}]})
    return {"A": sessions, "B": spikes}, {
        "seed": seed, "token_count_method": text_mode,
        "A": {"tenants": 12, "sessions": 320, "turns_per_session": 4, "requests": len(sessions),
              "system_prompt_tokens_min": min(map(tokens, systems)), "system_prompt_tokens_max": max(map(tokens, systems)),
              "final_message_content_tokens_min": min(lengths), "final_message_content_tokens_max": max(lengths),
              "final_message_content_tokens_mean": statistics.mean(lengths),
              "distinct_content_token_estimate": unique_tokens,
              "arrival": "seeded exponential interarrival from each session's turn-0 offset",
              "turn0_content_tokens_sum": sum(sum(tokens(m["content"]) for m in row["messages"])
                                               for row in sessions if row["turn"] == 0),
              "corpus": "synthetic technical dialogues with a fixed mixture of follow-up lengths"},
        "B": {"documents": len(docs), "requests": len(spikes), "tail_zipf_exponent": 1.2,
              "hot_document": "0", "hot_request_count": dominant, "hot_request_fraction": dominant / len(spikes),
              "requests_by_document": dict(sorted(Counter(order).items())),
              "content_tokens_by_document": [tokens(doc) for doc in docs],
              "arrival_block_requests": 32,
              "document_tokens_min": min(map(tokens, docs)), "document_tokens_max": max(map(tokens, docs)),
              "arrival": "seeded burst schedule with alternating interarrival rates"},
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--tokenizer", type=Path)
    parser.add_argument("--seed", type=int, default=SEED)
    args = parser.parse_args()
    if args.tokenizer:
        from tokenizers import Tokenizer
        tokenizer = Tokenizer.from_file(str(args.tokenizer))
        def tokens(text):
            return len(tokenizer.encode(text, add_special_tokens=False).ids)
        mode = "Qwen tokenizer.json without chat-template wrappers"
    else:
        def tokens(text):
            return len(re.findall(r"[A-Za-z]+|[0-9]{1,3}|[^\sA-Za-z0-9]", text))
        mode = "CPU lexical estimator for workload generation"
    workloads, manifest = make_workloads(tokens, mode, args.seed)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.manifest.parent.mkdir(parents=True, exist_ok=True)
    with gzip.GzipFile(args.output, "wb", mtime=0) as out:
        out.write(json.dumps(workloads, separators=(",", ":"), ensure_ascii=False).encode())
    args.manifest.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(manifest, indent=2))


if __name__ == "__main__":
    main()

