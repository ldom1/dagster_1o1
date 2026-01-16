"""
Dynamic workflow with SLURM integration.

Each operation runs as a separate SLURM job. For the dynamic generate_outage operation,
each loop iteration (each outage generation) runs as a separate SLURM job.

Alternative approach: DaskSlurmCluster from dask-jobqueue could be used for better
parallel execution and resource management. Example:
    from dask_jobqueue import SLURMCluster
    cluster = SLURMCluster(...)
    client = Client(cluster)
    # Use client.map() or client.submit() for parallel execution
"""

import json
import os
import pickle
import subprocess
from pathlib import Path
from uuid import uuid4

import dagster as dg
import numpy as np
from loguru import logger

from dagster_1o1.config import DYNAMIC_WORKFLOWS_SLURM_TMP_DIR, TMP_DIR
from dagster_1o1.defs.core.slurm_manager import (
    TasExitCode,
    _wait_for_completion,
    write_sbatch,
)
from dagster_1o1.defs.core.tasks import Task


class DynamicJobConfig(dg.Config):
    nb_runs: int
    p: float
    size: int


class GenerateOutageTask(Task):
    def __init__(self, id: str, run_id: int, p: float, size: int, output_path: Path):
        super().__init__(
            id, f"GenerateOutage_{run_id}", f"Generate outage for run {run_id}"
        )
        self.run_id = run_id
        self.p = p
        self.size = size
        self.output_path = output_path

    def run(self):
        logger.info(
            f"Generating outage for run {self.run_id} with probability {self.p} and size {self.size}..."
        )
        outage = np.random.binomial(n=1, p=self.p, size=self.size)
        os.makedirs(self.output_path.parent, exist_ok=True)
        np.save(self.output_path, outage)
        logger.info(f"Outage for run {self.run_id} saved to {self.output_path}")
        return True


class AggregateOutagesTask(Task):
    def __init__(self, id: str, input_paths: list[Path], output_path: Path):
        super().__init__(id, "AggregateOutages", "Aggregate outages")
        self.input_paths = input_paths
        self.output_path = output_path

    def run(self):
        logger.info(f"Aggregating {len(self.input_paths)} outages...")
        outages = [np.load(path) for path in self.input_paths]
        aggregated = np.sum(outages, axis=0)
        os.makedirs(self.output_path.parent, exist_ok=True)
        np.save(self.output_path, aggregated)
        logger.info(f"Aggregated outage saved to {self.output_path}")
        return True


class ComputeKPITask(Task):
    def __init__(self, id: str, input_path: Path, output_path: Path):
        super().__init__(id, "ComputeKPI", "Compute KPI")
        self.input_path = input_path
        self.output_path = output_path

    def run(self):
        logger.info(f"Computing KPI from {self.input_path}...")
        aggregated_outage = np.load(self.input_path)
        kpi = {
            "nb_outages": int(aggregated_outage.sum()),
            "nb_time_steps": int(aggregated_outage.size),
            "percentage_outages": float(
                aggregated_outage.sum() / aggregated_outage.size * 100
            ),
        }
        os.makedirs(self.output_path.parent, exist_ok=True)
        with open(self.output_path, "w") as f:
            json.dump(kpi, f)
        logger.info(f"KPI computed and saved to {self.output_path}: {kpi}")
        return True


class PersistKPITask(Task):
    def __init__(self, id: str, input_path: Path, output_path: Path):
        super().__init__(id, "PersistKPI", "Persist KPI")
        self.input_path = input_path
        self.output_path = output_path

    def run(self):
        logger.info(f"Persisting KPI from {self.input_path}...")
        with open(self.input_path, "r") as f:
            kpi = json.load(f)
        os.makedirs(self.output_path.parent, exist_ok=True)
        with open(self.output_path, "w") as f:
            json.dump(kpi, f)
        logger.info(f"KPI persisted to {self.output_path}: {kpi}")
        return True


def _submit_slurm_job(task: Task) -> str:
    """Submit a SLURM job and return the job ID without waiting."""
    filename = f"{TMP_DIR}/artifacts/tasks/task_{uuid4()}.pkl"
    os.makedirs(os.path.dirname(filename), exist_ok=True)
    with open(filename, "wb") as f:
        pickle.dump(task, f)

    sbatch_file = write_sbatch(task_pickle_file=filename)
    result = subprocess.run(["sbatch", sbatch_file], capture_output=True, text=True)
    job_id = result.stdout.strip().split()[-1]
    return job_id


@dg.op(name="generate_outage_slurm", out=dg.DynamicOut())
def generate_outage_slurm(context: dg.OpExecutionContext, config: DynamicJobConfig):
    outage_dir = DYNAMIC_WORKFLOWS_SLURM_TMP_DIR / "outages"
    os.makedirs(outage_dir, exist_ok=True)

    # Submit all jobs in parallel
    job_ids = []
    output_paths = []
    for run_id in range(config.nb_runs):
        context.log.info(f"Submitting SLURM job for outage generation {run_id}...")
        output_path = outage_dir / f"outage_{run_id}.npy"
        task = GenerateOutageTask(
            id=str(uuid4()),
            run_id=run_id,
            p=config.p,
            size=config.size,
            output_path=output_path,
        )
        job_id = _submit_slurm_job(task)
        job_ids.append(job_id)
        output_paths.append(output_path)
        context.log.info(f"Submitted SLURM job {job_id} for outage {run_id}")

    # Wait for all jobs to complete
    context.log.info(f"Waiting for {len(job_ids)} SLURM jobs to complete...")
    for i, job_id in enumerate(job_ids):
        exit_code = _wait_for_completion(job_id)
        if exit_code == TasExitCode.SUCCESS:
            context.log.info(
                f"SLURM job {job_id} for outage {i} completed successfully"
            )
            outage = np.load(output_paths[i])
            yield dg.DynamicOutput(outage, mapping_key=f"outage_{i}")
        else:
            context.log.error(f"SLURM job {job_id} for outage {i} failed")


@dg.op(name="aggregate_outages_slurm")
def aggregate_outages_slurm(
    context: dg.OpExecutionContext, outages: list[np.ndarray]
) -> np.ndarray:
    context.log.info(f"Aggregating {len(outages)} outages via SLURM...")

    outage_dir = DYNAMIC_WORKFLOWS_SLURM_TMP_DIR / "outages"
    input_paths = [outage_dir / f"outage_{i}.npy" for i in range(len(outages))]
    output_path = DYNAMIC_WORKFLOWS_SLURM_TMP_DIR / "aggregated_outage.npy"

    # Verify all input files exist
    for path in input_paths:
        if not path.exists():
            raise FileNotFoundError(f"Expected outage file not found: {path}")

    task = AggregateOutagesTask(
        id=str(uuid4()),
        input_paths=input_paths,
        output_path=output_path,
    )
    job_id = _submit_slurm_job(task)
    context.log.info(f"Submitted aggregation SLURM job {job_id}")
    exit_code = _wait_for_completion(job_id)
    if exit_code == TasExitCode.SUCCESS:
        if not output_path.exists():
            raise FileNotFoundError(
                f"Aggregated outage file not created: {output_path}"
            )
        aggregated = np.load(output_path)
        context.log.info(
            f"Aggregation completed: shape={aggregated.shape}, sum={aggregated.sum()}"
        )
        return aggregated
    else:
        context.log.error("SLURM aggregation job failed")
        raise Exception("Aggregation failed")


@dg.op(name="compute_kpi_slurm")
def compute_kpi_slurm(
    context: dg.OpExecutionContext, aggregated_outage: np.ndarray
) -> dict:
    context.log.info("Computing KPI via SLURM for aggregated outage...")

    input_path = DYNAMIC_WORKFLOWS_SLURM_TMP_DIR / "aggregated_outage.npy"
    os.makedirs(input_path.parent, exist_ok=True)
    np.save(input_path, aggregated_outage)
    context.log.info(
        f"Saved aggregated outage to {input_path}, shape={aggregated_outage.shape}, sum={aggregated_outage.sum()}"
    )

    if not input_path.exists():
        raise FileNotFoundError(f"Failed to save aggregated outage to {input_path}")

    output_path = DYNAMIC_WORKFLOWS_SLURM_TMP_DIR / "kpi.json"

    task = ComputeKPITask(
        id=str(uuid4()),
        input_path=input_path,
        output_path=output_path,
    )
    job_id = _submit_slurm_job(task)
    context.log.info(f"Submitted KPI computation SLURM job {job_id}")
    exit_code = _wait_for_completion(job_id)
    if exit_code == TasExitCode.SUCCESS:
        if not output_path.exists():
            raise FileNotFoundError(f"KPI file not created: {output_path}")
        with open(output_path, "r") as f:
            kpi = json.load(f)
        context.log.info(f"KPI computed: {kpi}")
        return kpi
    else:
        context.log.error("SLURM KPI computation job failed")
        raise Exception("KPI computation failed")


@dg.op(name="persist_kpis_slurm")
def persist_kpis_slurm(context: dg.OpExecutionContext, compute_kpi: dict):
    context.log.info(f"Persisting KPI via SLURM: {compute_kpi}...")

    input_path = DYNAMIC_WORKFLOWS_SLURM_TMP_DIR / "kpi.json"
    output_path = DYNAMIC_WORKFLOWS_SLURM_TMP_DIR / "kpi.json"

    # Ensure input file exists (should be created by compute_kpi_slurm)
    if not input_path.exists():
        os.makedirs(input_path.parent, exist_ok=True)
        with open(input_path, "w") as f:
            json.dump(compute_kpi, f)
        context.log.info(f"Created KPI input file at {input_path}")

    task = PersistKPITask(
        id=str(uuid4()),
        input_path=input_path,
        output_path=output_path,
    )
    job_id = _submit_slurm_job(task)
    context.log.info(f"Submitted persistence SLURM job {job_id}")
    exit_code = _wait_for_completion(job_id)
    if exit_code == TasExitCode.SUCCESS:
        context.log.info(f"KPI persisted to {output_path}")
        return True
    else:
        context.log.error("SLURM persistence job failed")
        raise Exception("Persistence failed")


@dg.job
def dynamic_workflow_slurm():
    logger = dg.get_dagster_logger()
    logger.info("Starting dynamic workflow with SLURM...")

    outages = generate_outage_slurm()
    aggregated = aggregate_outages_slurm(outages=outages.collect())
    kpi = compute_kpi_slurm(aggregated_outage=aggregated)
    persist_kpis_slurm(compute_kpi=kpi)

    logger.info("Dynamic workflow with SLURM completed...")
