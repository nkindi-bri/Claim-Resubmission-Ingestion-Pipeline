
from fastapi import FastAPI, UploadFile, File, HTTPException
from fastapi.responses import JSONResponse
from tempfile import NamedTemporaryFile
from pathlib import Path
import json
from datetime import datetime, timezone

# Import run() from pipeline.py
from pipeline import run

app = FastAPI(title="Claim Resubmission Candidates API")

@app.post("/candidates")
async def candidates(alpha: UploadFile = File(None), beta: UploadFile = File(None)):
    if not alpha and not beta:
        raise HTTPException(400, "Provide at least one file: alpha or beta")

    with NamedTemporaryFile(delete=False, suffix=".csv") as a_tmp, \
         NamedTemporaryFile(delete=False, suffix=".json") as b_tmp, \
         NamedTemporaryFile(delete=False, suffix=".json") as out_tmp, \
         NamedTemporaryFile(delete=False, suffix=".json") as metrics_tmp:

        a_path = Path(a_tmp.name)
        b_path = Path(b_tmp.name)
        out_path = Path(out_tmp.name)
        metrics_path = Path(metrics_tmp.name)

        if alpha:
            a_path.write_bytes(await alpha.read())
        else:
            a_path.unlink(missing_ok=True)

        if beta:
            b_path.write_bytes(await beta.read())
        else:
            b_path.unlink(missing_ok=True)

        today = "2025-07-30"
        run(a_path if a_path.exists() else None,
            b_path if b_path.exists() else None,
            out_path, metrics_path, today)

        data = json.loads(out_path.read_text())
        metrics = json.loads(metrics_path.read_text())

    return JSONResponse({"candidates": data, "metrics": metrics})
