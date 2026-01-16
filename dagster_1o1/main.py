import fastapi
from loguru import logger

from dagster_1o1.launch import trigger_slurm_pipeline as launch_pipeline
from dagster_1o1.models import TriggerSlurmPipelineRequest

app = fastapi.FastAPI()


logger.info("Starting DAGSTER 1o1 API...")


@app.get("/")
def read_root():
    return {"message": "Hello, World!"}


@app.post("/trigger_slurm_pipeline")
async def trigger_slurm_pipeline(request: TriggerSlurmPipelineRequest):
    await launch_pipeline(
        request.input_dir, request.output_dir, request.kpi_dir, request.persistence_dir
    )
    return {"message": "SLURM pipeline triggered successfully"}


logger.success("DAGSTER 1o1 API started successfully")

# Example curl request
"""
curl -X POST http://localhost:8000/trigger_slurm_pipeline \
-H "Content-Type: application/json" \
-d '{"input_dir": "/data/input", "output_dir": "/data/output", "kpi_dir": "/data/kpi", "persistence_dir": "/data/logs"}'
"""
