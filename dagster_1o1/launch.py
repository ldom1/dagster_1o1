import os

from dagster import DagsterInstance

from dagster_1o1.definitions import defs

os.environ["DAGSTER_HOME"] = "/home/lgiron/lab_perso/dagster_1o1"


async def trigger_slurm_pipeline(
    input_dir: str,
    output_dir: str,
    kpi_dir: str,
    persistence_dir: str,
):
    instance = DagsterInstance.get()
    job = defs.resolve_job_def(name="slurm_job")
    run_config = {
        "ops": {
            "slurm_simulate": {
                "config": {"input_dir": input_dir, "output_dir": output_dir}
            },
            "slurm_kpi": {"config": {"kpi_dir": kpi_dir}},
            "slurm_persistence": {"config": {"persistence_dir": persistence_dir}},
        }
    }
    job.execute_in_process(instance=instance, run_config=run_config)


if __name__ == "__main__":
    input_dir = "/data/input"
    output_dir = "/data/output"
    kpi_dir = "/data/kpi"
    persistence_dir = "/data/logs"
    trigger_slurm_pipeline(input_dir, output_dir, kpi_dir, persistence_dir)
