import dagster as dg
from dagster_slurm import BashLauncher, ComputeResource


@dg.asset
def dg_slurm_task_1(context: dg.AssetExecutionContext, compute: ComputeResource):
    script_path = dg.file_relative_path(__file__, "../core/slurm_task_1.py")

    completed = compute.run(
        context=context,
        payload_path=script_path,
        launcher=BashLauncher(),
    )
    yield from completed.get_results()


@dg.asset(deps=[dg_slurm_task_1])
def dg_slurm_task_2(context: dg.AssetExecutionContext, compute: ComputeResource):
    script_path = dg.file_relative_path(__file__, "../core/slurm_task_2.py")

    completed = compute.run(
        context=context,
        payload_path=script_path,
        launcher=BashLauncher(),
    )
    yield from completed.get_results()
