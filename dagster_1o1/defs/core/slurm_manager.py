import datetime
import os
import pickle
import subprocess
import time
import uuid
from enum import Enum

from loguru import logger
from pydantic import BaseModel

from dagster_1o1.config import TMP_DIR
from dagster_1o1.defs.core.tasks import Task


class SlurmConfig(BaseModel):
    job_name: str
    output_file: str
    error_file: str
    time: str = datetime.datetime.now().strftime("%H:%M:%S")
    partition: str
    nodes: int
    ntasks_per_node: int
    cpus_per_task: int
    mem: str
    mail_type: str = "END,FAIL"


class TasExitCode(Enum):
    SUCCESS = 0
    FAILURE = 1
    PARTIAL_SUCCESS = 2


def write_sbatch(task_pickle_file: str):
    """Write a SLURM sbatch script that will unpickle and run the task."""
    run_id = uuid.uuid1()
    sbatch_file = f"{TMP_DIR}/artifacts/jobs/sbatch_{run_id}.sh"
    os.makedirs(os.path.dirname(sbatch_file), exist_ok=True)

    # Config
    job_name = f"dagster-1o1-{run_id}"
    logs_dir = f"{TMP_DIR}/logs"
    os.makedirs(logs_dir, exist_ok=True)
    output_log = f"{logs_dir}/{job_name}.out"
    error_log = f"{logs_dir}/{job_name}.err"
    partition = "local"

    slurm_config = SlurmConfig(
        job_name=job_name,
        output_file=output_log,
        error_file=error_log,
        partition=partition,
        nodes=1,
        ntasks_per_node=1,
        cpus_per_task=1,
        mem="100m",
    )

    # Write the sbatch script
    with open(sbatch_file, "w") as f:
        f.write("#!/bin/bash\n")
        f.write(f"#SBATCH --job-name={slurm_config.job_name}\n")
        f.write(f"#SBATCH --output={slurm_config.output_file}\n")
        f.write(f"#SBATCH --error={slurm_config.error_file}\n")
        f.write(f"#SBATCH --time={slurm_config.time}\n")
        f.write(f"#SBATCH --partition={slurm_config.partition}\n")
        f.write(f"#SBATCH --nodes={slurm_config.nodes}\n")
        f.write(f"#SBATCH --ntasks-per-node={slurm_config.ntasks_per_node}\n")
        f.write(f"#SBATCH --cpus-per-task={slurm_config.cpus_per_task}\n")
        f.write(f"#SBATCH --mem={slurm_config.mem}\n")
        f.write(f"#SBATCH --mail-type={slurm_config.mail_type}\n")
        f.write("\n")
        f.write(f"# Unpickle and run the task from {task_pickle_file}\n")
        f.write('uv run python -c "')
        f.write("import pickle; ")
        f.write(f"task = pickle.load(open('{task_pickle_file}', 'rb')); ")
        f.write("task.run(); ")
        f.write('"\n')
    return sbatch_file


def _wait_for_completion(job_id: str) -> bool:
    """Wait for SLURM job to complete"""
    while True:
        result = subprocess.run(
            ["scontrol", "show", "job", job_id],
            capture_output=True,
            text=True,
            check=True,
        )
        if "COMPLETED" in result.stdout:
            return TasExitCode.SUCCESS
        elif "FAILED" in result.stdout:
            return TasExitCode.FAILURE
        elif "CANCELLED" in result.stdout:
            return TasExitCode.FAILURE
        elif "TIMEOUT" in result.stdout:
            return TasExitCode.FAILURE
        elif "PREEMPTED" in result.stdout:
            return TasExitCode.FAILURE
        elif "NODE_FAIL" in result.stdout:
            return TasExitCode.FAILURE
        elif "OUT_OF_MEMORY" in result.stdout:
            return TasExitCode.FAILURE
        time.sleep(1)


def run(task: Task, wait_for_completion: bool = True):
    """Pickle the task and launch it using SLURM."""
    # Pickle the task
    filename = f"{TMP_DIR}/artifacts/tasks/task_{uuid.uuid1()}.pkl"
    os.makedirs(os.path.dirname(filename), exist_ok=True)
    with open(filename, "wb") as f:
        pickle.dump(task, f)

    # Write the sbatch script
    sbatch_file = write_sbatch(task_pickle_file=filename)

    # Submit the job to SLURM
    result = subprocess.run(["sbatch", sbatch_file], capture_output=True, text=True)
    job_id = result.stdout.strip().split()[-1]

    if wait_for_completion:
        task_exit_code = _wait_for_completion(job_id)
        logger.info(f"SLURM job {job_id} completed with exit code {task_exit_code}")
        return task_exit_code


if __name__ == "__main__":
    task = Task(id=1, name="Task 1", description="Task Slurm 1o1")
    run(task)
