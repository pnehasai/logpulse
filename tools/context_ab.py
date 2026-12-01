"""
Does OpenTelemetry context make the LLM's fixes better? A blind A/B test.

1. Run:   replay one recorded OTLP session (recorded with OTLP_RECORD_FILE, so
          every record carries its attributes) into two fresh apps:
            - LLM_CONTEXT=0: the LLM sees the log text only (the old behaviour)
            - LLM_CONTEXT=1: the LLM also sees the OpenTelemetry attributes
          Same logs, same code, same model; only the context differs.
2. Sheet: for every log the LLM learned a rule from in BOTH runs, one row with
          the two fixes in random order, labelled A and B, so you can't tell
          which run wrote which. The answer key is saved separately.
3. Rate:  fill in quality_A and quality_B (useful / vague / wrong) in Excel.
4. Score: python tools/context_ab.py --score results/context-ab-<time>.csv
          un-blinds the sheet and prints useful / vague / wrong per run.

Needs Redis + Kafka (docker compose up -d), GROQ_API_KEY, and nothing else on port 8000.

    python tools/context_ab.py --recording results/demo-recording-3.jsonl
"""
import argparse
import csv
import json
import os
import random
import sqlite3
import subprocess
import sys
import time
from collections import Counter
from pathlib import Path

from replay_dataset import RESULTS_DIR, ROOT, load_recording, replay
from run_heldout import PORT, wait_for_app

RATINGS = ("useful", "vague", "wrong")


def run_once(rows: list[dict], with_context: bool, run_id: str, rate: float) -> Path:
    db = RESULTS_DIR / f"{run_id}.db"
    env = {**os.environ, "LOGPULSE_DB": str(db), "LOGPULSE_REDIS_KEY": f"logpulse:{run_id}:rules",
           "KAFKA_TOPIC": f"logpulse-{run_id}", "KAFKA_TOPIC_PARTITIONS": "1",
           "LLM_CONTEXT": "1" if with_context else "0", "PYTHONIOENCODING": "utf-8"}
    log_dir = RESULTS_DIR / "context-ab-logs"
    log_dir.mkdir(parents=True, exist_ok=True)
    log = (log_dir / f"{run_id}.log").open("w", encoding="utf-8")
    app = subprocess.Popen([sys.executable, "-m", "uvicorn", "app:app", "--host", "127.0.0.1", "--port", str(PORT)],
                           cwd=ROOT, env=env, stdout=log, stderr=subprocess.STDOUT)
    try:
        wait_for_app(app)
        print(f"\n=== {'WITH' if with_context else 'WITHOUT'} context: replaying {len(rows)} logs ===")
        replay(rows, f"http://127.0.0.1:{PORT}", os.environ.get("INGEST_API_KEY", ""), rate)
    finally:
        app.terminate()
        try:
            app.wait(timeout=15)
        except subprocess.TimeoutExpired:
            app.kill()
    return db


def learned_fixes(db: Path) -> dict[str, dict]:
    """source message -> the rule's fix, regex and the context the LLM saw."""
    conn = sqlite3.connect(db)
    try:
        rows = conn.execute(
            "SELECT s.message, s.context, r.cached_fix, r.regex_pattern FROM compiled_rules_cache r "
            "JOIN system_logs s ON s.id = r.source_log_id ORDER BY r.id"
        ).fetchall()
    finally:
        conn.close()
    return {m: {"context": c or "", "fix": f, "regex": r} for m, c, f, r in rows}


def usage(db: Path) -> tuple[int, int]:
    conn = sqlite3.connect(db)
    try:
        calls, tokens = conn.execute("SELECT COUNT(*), COALESCE(SUM(total_tokens), 0) FROM llm_calls").fetchone()
    finally:
        conn.close()
    return calls, tokens


def build_sheet(without_db: Path, with_db: Path, out: Path, seed: int) -> None:
    without, with_ = learned_fixes(without_db), learned_fixes(with_db)
    shared = [m for m in with_ if m in without]
    rng = random.Random(seed)
    key, rows = {}, []
    for i, message in enumerate(shared, 1):
        context_is_a = rng.random() < 0.5
        a, b = (with_[message], without[message]) if context_is_a else (without[message], with_[message])
        key[i] = "A" if context_is_a else "B"
        rows.append({"row": i, "log": message, "otel_context": with_[message]["context"],
                     "fix_A": a["fix"], "fix_B": b["fix"], "quality_A": "", "quality_B": "", "notes": ""})
    with out.open("w", newline="", encoding="utf-8-sig") as f:
        writer = csv.DictWriter(f, fieldnames=["row", "log", "otel_context", "fix_A", "fix_B",
                                               "quality_A", "quality_B", "notes"])
        writer.writeheader()
        writer.writerows(rows)
    out.with_suffix(".key.json").write_text(json.dumps({
        "context_fix_is": key,
        "without_context_db": without_db.name, "with_context_db": with_db.name,
        "only_in_one_run": {"without": [m for m in without if m not in with_],
                            "with": [m for m in with_ if m not in without]},
    }, indent=2))
    print(f"\n{len(rows)} logs got a rule in both runs -> {out}")
    print(f"Answer key (don't open before rating) -> {out.with_suffix('.key.json')}")


def score(sheet: Path) -> None:
    key = json.loads(sheet.with_suffix(".key.json").read_text())["context_fix_is"]
    counts = {"with context": Counter(), "without context": Counter()}
    with sheet.open(encoding="utf-8-sig") as f:
        for row in csv.DictReader(f):
            context_col = key[str(row["row"])]
            for col in ("A", "B"):
                rating = (row[f"quality_{col}"] or "").strip().lower()
                if rating:
                    counts["with context" if col == context_col else "without context"][rating] += 1
    print(f"{'':16}" + "".join(f"{r:>8}" for r in RATINGS) + f"{'rated':>8}")
    for name, c in counts.items():
        print(f"{name:16}" + "".join(f"{c[r]:>8}" for r in RATINGS) + f"{sum(c.values()):>8}")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--recording", type=Path, help="a session recorded with OTLP_RECORD_FILE")
    parser.add_argument("--limit", type=int, default=3000)
    parser.add_argument("--rate", type=float, default=50.0)
    parser.add_argument("--seed", type=int, default=7)
    parser.add_argument("--score", type=Path, help="score a filled-in sheet instead of running")
    args = parser.parse_args()

    if args.score:
        score(args.score)
        return
    if not args.recording:
        raise SystemExit("give --recording (to run) or --score (to score a filled sheet)")
    if not os.environ.get("GROQ_API_KEY"):
        raise SystemExit("GROQ_API_KEY is not set in this terminal")

    rows = load_recording(args.recording)[: args.limit]
    with_ctx = sum(1 for r in rows if r.get("context"))
    print(f"{len(rows)} logs, {with_ctx} with OpenTelemetry context")
    if not with_ctx:
        raise SystemExit("this recording has no context; record a new session with the current app.py")

    stamp = time.strftime("%Y%m%d-%H%M%S")
    without_db = run_once(rows, False, f"context-ab-off-{stamp}", args.rate)
    with_db = run_once(rows, True, f"context-ab-on-{stamp}", args.rate)
    for name, db in (("without context", without_db), ("with context", with_db)):
        calls, tokens = usage(db)
        print(f"{name:16} {calls} LLM calls, {tokens} tokens")
    build_sheet(without_db, with_db, RESULTS_DIR / f"context-ab-{stamp}.csv", args.seed)


if __name__ == "__main__":
    main()
