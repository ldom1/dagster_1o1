import json

import dagster as dg
import numpy as np

from dagster_1o1.config import DYNAMIC_WORKFLOWS_TMP_DIR


class DynamicJobConfig(dg.Config):
    nb_runs: int
    p: float
    size: int


@dg.op(name="generate_outage", out=dg.DynamicOut())
def generate_outage(
    context: dg.OpExecutionContext, config: DynamicJobConfig
) -> np.ndarray:
    for run_id in range(config.nb_runs):
        context.log.info(
            f"Generating outage for run {run_id} with probability {config.p} and size {config.size}..."
        )
        outage = np.random.binomial(n=1, p=config.p, size=config.size)
        yield dg.DynamicOutput(outage, mapping_key=f"outage_{run_id}")


@dg.op(name="aggregate_outages")
def aggregate_outages(
    context: dg.OpExecutionContext, outages: list[np.ndarray]
) -> np.ndarray:
    context.log.info(f"Aggregating {len(outages)} outages...")
    return np.sum(outages, axis=0)


@dg.op(name="compute_kpi")
def compute_kpi(context: dg.OpExecutionContext, aggregated_outage: np.ndarray) -> dict:
    context.log.info(f"Computing KPI for aggregated outage: {aggregated_outage}...")
    return {
        "nb_outages": int(aggregated_outage.sum()),
        "nb_time_steps": int(aggregated_outage.size),
        "percentage_outages": float(
            aggregated_outage.sum() / aggregated_outage.size * 100
        ),
    }


@dg.op(name="persist_kpis")
def persist(context: dg.OpExecutionContext, compute_kpi: dict):
    context.log.info(f"Persisting KPI: {compute_kpi}...")
    with open(DYNAMIC_WORKFLOWS_TMP_DIR / "kpi.json", "w") as f:
        json.dump(compute_kpi, f)
    return True


@dg.job
def dynamic_workflow():
    logger = dg.get_dagster_logger()
    logger.info("Starting dynamic workflow...")

    # Generate runs
    outages = generate_outage()
    # Aggregate outages
    aggregated = aggregate_outages(outages=outages.collect())
    # Compute KPI
    kpi = compute_kpi(aggregated_outage=aggregated)
    # Persist KPI
    persist(compute_kpi=kpi)

    logger.info("Dynamic workflow completed...")
