"""Compare only the system prompt on identical observations; no API call by default."""
from __future__ import annotations

import argparse
from copy import deepcopy
import csv
from getpass import getpass
import hashlib
import json
import os
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT / "app"))
import solar_diag as diag


def save(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def main():
    diag.force_utf8_stdout()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--inputs", required=True, type=Path)
    parser.add_argument("--out", required=True, type=Path, help="New output directory")
    parser.add_argument("--repeat", default=1, type=int)
    parser.add_argument("--model", help="Same model for A and B; otherwise the V5.2 default")
    parser.add_argument("--real", action="store_true", help="Call Solar; use UPSTAGE_API_KEY or hidden terminal input")
    args = parser.parse_args()
    if args.repeat < 1:
        parser.error("--repeat must be positive")
    if args.out.exists():
        parser.error("--out must not exist; preserve previous results")
    key = os.environ.get(diag.API_KEY_ENV, "").strip() if args.real else None
    if args.real and not key and sys.stdin.isatty():
        key = getpass("Solar API key (hidden): ").strip()
    if args.real and not key:
        parser.error("Set UPSTAGE_API_KEY in your terminal; never put it in a file or chat")
    diag.ART = args.inputs.resolve(strict=True)
    runs = diag.list_runs()
    if not runs:
        parser.error("No saved observations")
    if any(diag.load_meta(run).get("scenario_reproduced") is False for run in runs):
        parser.error("A scenario was not reproduced; do not score it as a valid trial")
    baseline = (ROOT / "tests" / "fixtures" / "v52-system-prompt.txt").read_text(encoding="utf-8")
    args.out.mkdir(parents=True)
    save(args.out / "batch.json", {
        "api_mode": "real" if args.real else "prepare_only", "repeat": args.repeat,
        "changed_factor": "system_prompt_only", "variants": ["A_original_v52", "B_whole_run"],
        "model": args.model or diag.SOLAR_MODEL,
        "source_inputs": str(diag.ART), "input_runs": runs,
        "baseline_prompt_sha256": hashlib.sha256(baseline.encode()).hexdigest(),
        "candidate_prompt_sha256": hashlib.sha256(diag.SYSTEM_PROMPT.encode()).hexdigest(),
        "note": "Raw model scores and accepted system decisions are separate. No fallback is a model success.",
    })
    rows = []
    for repeat in range(1, args.repeat + 1):
        for index, run_id in enumerate(runs, 1):
            original = diag.build_request(run_id)
            if args.model:
                original["model"] = args.model
            # Preserve the whole payload and all evidence IDs. Remove only the source run name.
            user = json.loads(original["messages"][1]["content"])
            user["run_ref"] = f"case-{index:03d}"
            original["messages"][1]["content"] = json.dumps(user, ensure_ascii=False)
            variants = [("A_original_v52", baseline), ("B_whole_run", diag.SYSTEM_PROMPT)]
            if (repeat + index) % 2:
                variants.reverse()
            requests = []
            for variant, prompt in variants:
                request = deepcopy(original)
                request["messages"][0]["content"] = prompt
                requests.append(request)
                folder = args.out / f"repeat-{repeat:02d}" / f"case-{index:03d}" / variant
                folder.mkdir(parents=True)
                save(folder / "request.json", request)
                row = {"run_id": run_id, "case_ref": f"case-{index:03d}", "repeat": repeat,
                       "variant": variant, "case": diag.load_meta(run_id)["case"],
                       "expected": diag.CRITERIA[diag.load_meta(run_id)["case"]],
                       "response_status": "prepared", "model": request["model"], "resolved_model": None,
                       "solar_raw_diagnosis": None, "solar_correct": None, "evidence_supports": None,
                       "accepted_diagnosis": None, "accepted_source": None, "error": None}
                if args.real:
                    error_kind = "api_error"
                    parsed = None
                    try:
                        raw = diag.call_solar(request, key)
                        save(folder / "response_raw.json", raw)
                        row["resolved_model"] = raw.get("model")
                        error_kind = "invalid_response"
                        parsed = diag.parse_diagnosis(raw["content"])
                    except (OSError, KeyError, IndexError, TypeError, ValueError) as exc:
                        row.update(response_status=error_kind, error=str(exc).replace(key, "[REDACTED]"))
                    else:
                        score = diag.evaluate(run_id, parsed)
                        save(folder / "solar.json", score)
                        row.update(response_status="evaluated", solar_raw_diagnosis=parsed["diagnosis"],
                                   solar_correct=score["diagnosis_match"], evidence_supports=score["evidence_supports"])
                    decision = diag.accepted_decision(diag.get_app_log_events(run_id), parsed,
                                                      diag.get_packet_summary(run_id),
                                                      error=None if parsed else row["response_status"])
                    save(folder / "decision.json", decision)
                    row.update(accepted_diagnosis=decision["accepted_diagnosis"], accepted_source=decision["source"])
                rows.append(row)
            assert requests[0]["messages"][1:] == requests[1]["messages"][1:]
    with (args.out / "comparison.csv").open("w", encoding="utf-8-sig", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows({k: diag.csv_value(v) for k, v in row.items()} for row in rows)
    print(f"Prepared {len(rows)} requests; real API calls: {len(rows) if args.real else 0}")
    return int(args.real and any(row["response_status"] != "evaluated" for row in rows))


if __name__ == "__main__":
    raise SystemExit(main())
