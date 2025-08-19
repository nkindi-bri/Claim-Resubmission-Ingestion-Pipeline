Install uv:
`curl -LsSf https://astral.sh/uv/install.sh | sh`

```bash
cd case1
uv venv
v run python pipeline.py --alpha data/emr_alpha.csv --beta data/emr_beta.json --today 2025-07-30
# API extra:
uv sync -E api
uv run uvicorn api:app --reload --port 8000