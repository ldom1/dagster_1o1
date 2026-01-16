from uuid import uuid4

import dagster as dg

from dagster_1o1.defs.core.slurm_manager import TasExitCode, run
from dagster_1o1.defs.core.tasks import Task


class SimulateConfig(dg.Config):
    input_dir: str
    output_dir: str


class KPIConfig(dg.Config):
    kpi_dir: str


class PersistenceConfig(dg.Config):
    persistence_dir: str


@dg.asset(
    description="Simulation task based on input_dir and storing results in output_dir"
)
def slurm_simulate(
    context: dg.AssetExecutionContext, config: SimulateConfig
) -> dg.MaterializeResult:
    task_id = str(uuid4())
    context.log.info(f"Starting SLURM Task Simulate {task_id}...")
    context.log.info(f"Input directory: {config.input_dir}")
    context.log.info(f"Output directory: {config.output_dir}")
    task = Task(
        id=task_id,
        name="Simulate",
        description="Simulation task based on input_dir and storing results in output_dir",
    )
    task_exit_code = run(task)
    if task_exit_code == TasExitCode.SUCCESS:
        context.log.info(
            f"SLURM Task Simulate {task_id} completed successfully in {task.wait_time} seconds"
        )
        value_data = {
            "exit_code": task_exit_code,
            "input_dir": config.input_dir,
            "output_dir": config.output_dir,
            "execution_time": task.wait_time,
        }
        return dg.MaterializeResult(
            metadata={
                "input_dir": config.input_dir,
                "output_dir": config.output_dir,
                "execution_time": task.wait_time,
            },
            value=value_data,
        )
    else:
        context.log.error(f"SLURM Task Simulate {task_id} failed")
        return dg.MaterializeResult(
            value={"exit_code": task_exit_code}, metadata={"status": "failed"}
        )


@dg.asset(description="KPI task based on kpi_dir and storing results in kpi_dir")
def slurm_kpi(
    context: dg.AssetExecutionContext, config: KPIConfig, slurm_simulate: dict
) -> dg.MaterializeResult:
    task_id = str(uuid4())
    context.log.info(f"Starting SLURM Task KPI {task_id}...")
    input_dir = slurm_simulate.get("input_dir", "N/A")
    output_dir = slurm_simulate.get("output_dir", "N/A")
    context.log.info(
        f"KPI directory: {config.kpi_dir}, computed based on simulation data input: {input_dir} "
        f"and output: {output_dir}"
    )
    task = Task(
        id=task_id,
        name="KPI",
        description="KPI task based on kpi_dir and storing results in kpi_dir",
    )
    task_exit_code = run(task)
    if task_exit_code == TasExitCode.SUCCESS:
        context.log.info(
            f"SLURM Task KPI {task_id} completed successfully in {task.wait_time} seconds"
        )
        value_data = {
            "exit_code": task_exit_code,
            "kpi_dir": config.kpi_dir,
            "execution_time": task.wait_time,
        }
        return dg.MaterializeResult(
            metadata={
                "kpi_dir": config.kpi_dir,
                "execution_time": task.wait_time,
            },
            value=value_data,
        )
    else:
        context.log.error(f"SLURM Task KPI {task_id} failed")
        return dg.MaterializeResult(
            value={"exit_code": task_exit_code}, metadata={"status": "failed"}
        )


@dg.asset(
    description="Persistence task based on kpi_dir and storing results in persistence_dir"
)
def slurm_persistence(
    context: dg.AssetExecutionContext,
    config: PersistenceConfig,
    slurm_kpi: dict,
) -> dg.MaterializeResult:
    task_id = str(uuid4())
    context.log.info(f"Starting SLURM Task Persistence {task_id}...")
    kpi_dir = slurm_kpi.get("kpi_dir", "N/A")
    context.log.info(
        f"Persistence directory: {config.persistence_dir}, based on KPI data: {kpi_dir}"
    )
    task = Task(
        id=task_id,
        name="Persistence",
        description="Persistence task based on kpi_dir and storing results in persistence_dir",
    )
    task_exit_code = run(task)
    if task_exit_code == TasExitCode.SUCCESS:
        context.log.info(
            f"SLURM Task Persistence {task_id} completed successfully in {task.wait_time} seconds"
        )
        value_data = {
            "exit_code": task_exit_code,
            "persistence_dir": config.persistence_dir,
            "execution_time": task.wait_time,
        }
        return dg.MaterializeResult(
            metadata={
                "persistence_dir": config.persistence_dir,
                "execution_time": task.wait_time,
            },
            value=value_data,
        )
    else:
        context.log.error(f"SLURM Task Persistence {task_id} failed")
        return dg.MaterializeResult(
            value={"exit_code": task_exit_code}, metadata={"status": "failed"}
        )
