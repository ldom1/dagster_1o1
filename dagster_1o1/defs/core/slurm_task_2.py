from dagster_pipes import PipesContext, open_dagster_pipes

from dagster_1o1.defs.core.tasks import Task


def slurm_task_2():
    context = PipesContext.get()
    context.log.info("Starting Task 2...")

    task = Task(id="2", name="SLURM Task 2", description="SLURM Task 2 description")
    result = task.run()
    if result:
        context.log.info(
            f"SLURM Task 2 completed successfully in {task.wait_time} seconds"
        )
    else:
        context.error("SLURM Task 2 failed")

    context.report_asset_materialization(
        metadata={
            "task_id": task.id,
            "task_name": task.name,
            "task_description": task.description,
            "task_wait_time": task.wait_time,
            "task_result": result,
        }
    )
    context.log.info("SLURM Task 2 complete!")


if __name__ == "__main__":
    with open_dagster_pipes() as context:
        slurm_task_2()
