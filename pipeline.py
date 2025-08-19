
#!/usr/bin/env python3
"""
Humaein Case Study #1: Claim Resubmission Ingestion Pipeline

- Ingest alpha CSV and beta JSON
- Normalize to a unified schema
- Apply resubmission eligibility logic
- Emit resubmission_candidates.json and basic metrics
- Log rejected/malformed records to logs/rejections.jsonl

Run:
    python pipeline.py --alpha data/emr_alpha.csv --beta data/emr_beta.json \
        --out resubmission_candidates.json --metrics metrics.json --today 2025-07-30
"""
import argparse, csv, json, logging, sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Dict, Any, List, Optional

LOG = logging.getLogger("pipeline")
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s"
)

# --- Business rules ---
RETRYABLE = {"missing modifier", "incorrect npi", "prior auth required"}
NON_RETRYABLE = {"authorization expired", "incorrect provider type"}

RECOMMENDATIONS = {
    "missing modifier": "Add the correct CPT/HCPCS modifier(s) and resubmit.",
    "incorrect npi": "Correct the rendering/billing NPI and resubmit.",
    "prior auth required": "Obtain prior authorization documentation and resubmit.",
    "incorrect provider type": "Route to appropriate provider type or update taxonomy; manual review.",
    "authorization expired": "Renew authorization; typically non-retryable without new auth."
}

def parse_iso_date(s: str) -> Optional[datetime]:
    try:
        # Accept YYYY-MM-DD or full ISO
        if len(s) == 10:
            return datetime.strptime(s, "%Y-%m-%d").replace(tzinfo=timezone.utc)
        # Try ISO format with time
        return datetime.fromisoformat(s).replace(tzinfo=timezone.utc)  # naive->UTC
    except Exception:
        return None

def normalize_alpha(row: Dict[str, str]) -> Optional[Dict[str, Any]]:
    """Map alpha CSV to unified schema"""
    try:
        claim_id = row.get("claim_id") or None
        patient_id = row.get("patient_id") or None
        procedure_code = row.get("procedure_code") or None
        denial_reason_raw = row.get("denial_reason")
        denial_reason = None if (denial_reason_raw is None or denial_reason_raw.strip().lower() in {"", "none", "null"}) else denial_reason_raw.strip()
        status = (row.get("status") or "").strip().lower()
        submitted_at_str = (row.get("submitted_at") or "").strip()
        submitted_at = parse_iso_date(submitted_at_str)
        if not claim_id or not procedure_code or not status or not submitted_at:
            return None
        return {
            "claim_id": claim_id,
            "patient_id": patient_id,
            "procedure_code": str(procedure_code),
            "denial_reason": denial_reason,
            "status": status,
            "submitted_at": submitted_at.isoformat().replace("+00:00", "Z"),
            "source_system": "alpha",
        }
    except Exception as e:
        LOG.exception("normalize_alpha failed: %s", e)
        return None

def normalize_beta(obj: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """Map beta JSON to unified schema"""
    try:
        claim_id = obj.get("id") or None
        patient_id = obj.get("member") or None
        procedure_code = obj.get("code") or None
        denial_reason_raw = obj.get("error_msg")
        denial_reason = None if (denial_reason_raw is None or str(denial_reason_raw).strip().lower() in {"", "none", "null"}) else str(denial_reason_raw).strip()
        status = (obj.get("status") or "").strip().lower()
        submitted_at_str = (obj.get("date") or "").strip()
        submitted_at = parse_iso_date(submitted_at_str)
        if not claim_id or not procedure_code or not status or not submitted_at:
            return None
        return {
            "claim_id": claim_id,
            "patient_id": patient_id,
            "procedure_code": str(procedure_code),
            "denial_reason": denial_reason,
            "status": status,
            "submitted_at": submitted_at.isoformat().replace("+00:00", "Z"),
            "source_system": "beta",
        }
    except Exception as e:
        LOG.exception("normalize_beta failed: %s", e)
        return None

def mock_llm_classifier(reason: Optional[str]) -> bool:
    """
    Mocked heuristic classifier for ambiguous reasons.
    Returns True if retryable, False otherwise.
    """
    if not reason:
        return False
    r = reason.strip().lower()

    # Heuristics (documented so they can be unit-tested):
    # - "form incomplete" or messages with "missing" => retryable (can fix and resubmit)
    # - "incorrect procedure" => non-retryable (coding error likely needs correction & possible rebilling rules)
    # - "not billable" => non-retryable
    # - default: non-retryable
    if "form incomplete" in r:
        return True
    if "missing" in r:
        return True
    if "incorrect procedure" in r:
        return False
    if "not billable" in r:
        return False
    return False

def recommended_changes_for(reason: Optional[str]) -> str:
    if not reason:
        return "Review denial and documentation; escalate for manual review."
    r = reason.strip().lower()
    for key, rec in RECOMMENDATIONS.items():
        if key in r:
            return rec
    if mock_llm_classifier(reason):
        return "Fix incomplete/missing information and resubmit."
    return "Likely non-retryable; manual coder/biller review required."

def eligible(record: Dict[str, Any], today: datetime, rejection_log) -> bool:
    """
    Determine if a claim is eligible for resubmission.
    Logs specific rejection reasons to rejection_log.
    """
    def reject(why: str):
        json.dump({"claim_id": record.get("claim_id"), "why": why, "source_system": record.get("source_system")}, rejection_log)
        rejection_log.write("\n")

    if record.get("status") != "denied":
        reject("status_not_denied")
        return False

    if not record.get("patient_id"):
        reject("missing_patient_id")
        return False

    submitted_at = parse_iso_date(record["submitted_at"].replace("Z", "+00:00"))
    if not submitted_at:
        reject("invalid_submitted_at")
        return False

    if (today - submitted_at) <= timedelta(days=7):
        reject("too_recent")
        return False

    dr = (record.get("denial_reason") or "").strip().lower()
    if dr in RETRYABLE:
        return True
    if dr in NON_RETRYABLE:
        reject("known_non_retryable")
        return False

    # Ambiguous -> LLM/heuristic classifier
    if mock_llm_classifier(record.get("denial_reason")):
        return True
    reject("ambiguous_non_retryable")
    return False

def run(alpha_path: Path, beta_path: Path, out_path: Path, metrics_path: Path, today_str: str):
    today = datetime.fromisoformat(today_str).replace(tzinfo=timezone.utc)
    metrics = {
        "total_processed": 0,
        "by_source": {"alpha": 0, "beta": 0},
        "flagged_for_resubmission": 0,
        "excluded": {
            "status_not_denied": 0,
            "missing_patient_id": 0,
            "too_recent": 0,
            "known_non_retryable": 0,
            "ambiguous_non_retryable": 0,
            "invalid_submitted_at": 0,
            "malformed": 0,
        },
    }

    candidates: List[Dict[str, Any]] = []
    rejection_log_path = Path("logs/rejections.jsonl")
    rejection_log_path.parent.mkdir(parents=True, exist_ok=True)

    with open(rejection_log_path, "w") as rej:
        # Ingest alpha CSV
        if alpha_path and alpha_path.exists():
            with open(alpha_path, newline="") as f:
                reader = csv.DictReader(f)
                for row in reader:
                    metrics["total_processed"] += 1
                    rec = normalize_alpha(row)
                    if not rec:
                        metrics["excluded"]["malformed"] += 1
                        json.dump({"raw": row, "why": "malformed_alpha"}, rej); rej.write("\n")
                        continue
                    metrics["by_source"]["alpha"] += 1
                    if eligible(rec, today, rej):
                        metrics["flagged_for_resubmission"] += 1
                        candidates.append({
                            "claim_id": rec["claim_id"],
                            "resubmission_reason": rec.get("denial_reason"),
                            "source_system": rec["source_system"],
                            "recommended_changes": recommended_changes_for(rec.get("denial_reason")),
                        })
                    else:
                        # increment specific exclusion reason from rej line just written
                        pass

        # Ingest beta JSON
        if beta_path and beta_path.exists():
            try:
                objs = json.loads(Path(beta_path).read_text())
                if not isinstance(objs, list):
                    raise ValueError("beta json must be a list of records")
            except Exception as e:
                LOG.error("Failed to read %s: %s", beta_path, e)
                metrics["excluded"]["malformed"] += 1
                with open(rejection_log_path, "a") as rej2:
                    json.dump({"why": "malformed_beta", "error": str(e)}, rej2); rej2.write("\n")
                objs = []

            for obj in objs:
                metrics["total_processed"] += 1
                rec = normalize_beta(obj)
                if not rec:
                    metrics["excluded"]["malformed"] += 1
                    json.dump({"raw": obj, "why": "malformed_beta_record"}, rej); rej.write("\n")
                    continue
                metrics["by_source"]["beta"] += 1
                if eligible(rec, today, rej):
                    metrics["flagged_for_resubmission"] += 1
                    candidates.append({
                        "claim_id": rec["claim_id"],
                        "resubmission_reason": rec.get("denial_reason"),
                        "source_system": rec["source_system"],
                        "recommended_changes": recommended_changes_for(rec.get("denial_reason")),
                    })

    # Post-process counts from rejection log (to get granular exclusion reasons)
    if rejection_log_path.exists():
        with open(rejection_log_path) as rjf:
            for line in rjf:
                try:
                    why = json.loads(line).get("why")
                    if why in metrics["excluded"]:
                        metrics["excluded"][why] += 1
                except Exception:
                    pass

    out_path.write_text(json.dumps(candidates, indent=2))
    metrics_path.write_text(json.dumps(metrics, indent=2))

    LOG.info("Wrote %s (%d candidates)", out_path, len(candidates))
    LOG.info("Metrics: %s", json.dumps(metrics))

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--alpha", type=Path, required=False, default=Path("data/emr_alpha.csv"))
    ap.add_argument("--beta", type=Path, required=False, default=Path("data/emr_beta.json"))
    ap.add_argument("--out", type=Path, required=False, default=Path("resubmission_candidates.json"))
    ap.add_argument("--metrics", type=Path, required=False, default=Path("metrics.json"))
    ap.add_argument("--today", type=str, required=False, default="2025-07-30")
    args = ap.parse_args()
    run(args.alpha, args.beta, args.out, args.metrics, args.today)

if __name__ == "__main__":
    main()
