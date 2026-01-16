import os

from dagster_slurm import (
    BashLauncher,
    ComputeResource,
    SlurmQueueConfig,
    SlurmResource,
    SSHConnectionResource,
)
from dagster_slurm.config.environment import ExecutionMode
from loguru import logger

MODE = os.getenv("DAGSTER_MODE", "LOCAL").upper()

logger.info(f"Running mode selected: {MODE}")

if MODE == "SLURM":
    ssh = SSHConnectionResource(
        host="localhost",
        port=22,
        user=os.getenv("USER", "user"),
        key_path=os.path.expanduser("~/.ssh/id_rsa_slurm"),
    )

    queue = SlurmQueueConfig(partition="local", num_nodes=1, cpus=1, mem_per_cpu="100M")

    slurm = SlurmResource(
        ssh=ssh, queue=queue, remote_base=os.path.expanduser("~/dagster_runs")
    )

    compute = ComputeResource(
        mode=ExecutionMode.SLURM, default_launcher=BashLauncher(), slurm=slurm
    )
else:
    compute = ComputeResource(mode=ExecutionMode.LOCAL, default_launcher=BashLauncher())
