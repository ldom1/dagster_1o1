from dagster import Definitions, load_assets_from_modules

from dagster_1o1.defs.assets import dagster_slurm as dagster_slurm_assets
from dagster_1o1.defs.assets import hello_world as hello_world_assets
from dagster_1o1.defs.assets import slurm as slurm_assets
from dagster_1o1.defs.assets import workflow as workflow_assets
from dagster_1o1.defs.assets.dynamic_workflow import dynamic_workflow
from dagster_1o1.defs.assets.dynamic_workflow_slurm import dynamic_workflow_slurm
from dagster_1o1.defs.jobs import (
    dg_slurm_job,
    hello_world_job,
    job_with_tasks,
    slurm_job,
)
from dagster_1o1.defs.resources import compute

defs = Definitions(
    assets=load_assets_from_modules(
        [hello_world_assets, workflow_assets, slurm_assets, dagster_slurm_assets]
    ),
    jobs=[
        hello_world_job,
        job_with_tasks,
        dg_slurm_job,
        slurm_job,
        dynamic_workflow,
        dynamic_workflow_slurm,
    ],
    asset_checks=[workflow_assets.task_6_check],
    resources={
        "compute": compute,
    },
)
