import dagster as dg

from dagster_1o1.defs.assets.dagster_slurm import dg_slurm_task_1, dg_slurm_task_2
from dagster_1o1.defs.assets.hello_world import hello, world
from dagster_1o1.defs.assets.slurm import slurm_kpi, slurm_persistence, slurm_simulate
from dagster_1o1.defs.assets.workflow import (
    task_1,
    task_2,
    task_3,
    task_4,
    task_5,
    task_6,
    task_6_check,
)

hello_world_job = dg.define_asset_job("hello_world_job", selection=[hello, world])

job_with_tasks = dg.define_asset_job(
    "job_with_tasks",
    selection=[task_1, task_2, task_3, task_4, task_5, task_6, task_6_check],
)

dg_slurm_job = dg.define_asset_job(
    "dg_slurm_job", selection=[dg_slurm_task_1, dg_slurm_task_2]
)

slurm_job = dg.define_asset_job(
    "slurm_job", selection=[slurm_simulate, slurm_kpi, slurm_persistence]
)
