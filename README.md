# Claim Resubmission Pipeline


## Run
```bash
python3 pipeline.py --alpha data/emr_alpha.csv --beta data/emr_beta.json --out resubmission_candidates.json --metrics metrics.json --today 2025-07-30
```

## Using uv 

```bash
uv venv
uv run claims-pipeline --alpha data/emr_alpha.csv --beta data/emr_beta.json --today 2025-07-30
uv sync -E api
uv run uvicorn api:app --reload --port 8000
```

### Dev
```bash
uv sync --group dev
uv run ruff check .
uv run mypy 
uv run pytest 
```
