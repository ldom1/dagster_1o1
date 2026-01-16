from pathlib import Path

import dagster as dg

from dagster_1o1.config import TMP_DIR
from dagster_1o1.defs.core.tasks import Task


@dg.asset(description="Task 1 of the workflow")
def task_1(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    context.log.info("Running task 1...")
    task = Task(id="1", name="Task 1", description="Task 1 description")
    result = task.run()
    result_path = TMP_DIR / "results" / "1.txt"
    result_data = result_path.read_text() if result_path.exists() else ""
    data = {
        "task_id": task.id,
        "result": result_data,
        "wait_time": task.wait_time,
        "status": "success" if result else "failed",
    }
    context.log.info(f"Task 1 completed: {data}")
    return dg.MaterializeResult(
        metadata={
            "task_id": task.id,
            "task_name": task.name,
            "wait_time": task.wait_time,
            "status": data["status"],
            "result_path": str(result_path),
        },
        value=data,
    )


@dg.asset(description="Task 2 of the workflow")
def task_2(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    context.log.info("Running task 2...")
    task = Task(id="2", name="Task 2", description="Task 2 description")
    result = task.run()
    result_path = TMP_DIR / "results" / "2.txt"
    result_data = result_path.read_text() if result_path.exists() else ""
    data = {
        "task_id": task.id,
        "result": result_data,
        "wait_time": task.wait_time,
        "status": "success" if result else "failed",
    }
    context.log.info(f"Task 2 completed: {data}")
    return dg.MaterializeResult(
        metadata={
            "task_id": task.id,
            "task_name": task.name,
            "wait_time": task.wait_time,
            "status": data["status"],
            "result_path": str(result_path),
        },
        value=data,
    )


@dg.asset(description="Task 3 consuming data from task_1 and task_2")
def task_3(
    context: dg.AssetExecutionContext,
    task_1: dg.MaterializeResult,
    task_2: dg.MaterializeResult,
) -> dg.MaterializeResult:
    context.log.info(
        f"Running task 3... Consuming data from task_1 (wait_time: {task_1['wait_time']}) and task_2 (wait_time: {task_2['wait_time']})"
    )
    task = Task(id="3", name="Task 3", description="Task 3 description")
    result = task.run()
    result_path = TMP_DIR / "results" / "3.txt"
    result_data = result_path.read_text() if result_path.exists() else ""
    combined_result = f"{task_1['result']} + {task_2['result']} -> {result_data}"
    data = {
        "task_id": task.id,
        "result": combined_result,
        "wait_time": task.wait_time,
        "status": "success" if result else "failed",
        "upstream": {"task_1": task_1, "task_2": task_2},
    }
    return dg.MaterializeResult(
        metadata={
            "task_id": task.id,
            "task_name": task.name,
            "wait_time": task.wait_time,
            "status": data["status"],
            "result_path": str(result_path),
            "upstream_tasks": ["task_1", "task_2"],
            "upstream_wait_times": [task_1["wait_time"], task_2["wait_time"]],
        },
        value=data,
    )


@dg.asset(description="Task 4 consuming data from task_3")
def task_4(
    context: dg.AssetExecutionContext, task_3: dg.MaterializeResult
) -> dg.MaterializeResult:
    upstream_data = task_3.value if hasattr(task_3, "value") and task_3.value else {}
    context.log.info(
        f"Running task 4... Consuming data from task_3 (wait_time: {upstream_data.get('wait_time', 'N/A')})"
    )
    task = Task(id="4", name="Task 4", description="Task 4 description")
    result = task.run()
    result_path = TMP_DIR / "results" / "4.txt"
    result_data = result_path.read_text() if result_path.exists() else ""
    data = {
        "task_id": task.id,
        "result": result_data,
        "wait_time": task.wait_time,
        "status": "success" if result else "failed",
        "upstream": upstream_data,
    }
    context.log.info(f"Task 4 completed: {data}")
    return dg.MaterializeResult(
        metadata={
            "task_id": task.id,
            "task_name": task.name,
            "wait_time": task.wait_time,
            "status": data["status"],
            "result_path": str(result_path),
        },
        value=data,
    )


@dg.asset(description="Task 5 consuming data from task_4")
def task_5(
    context: dg.AssetExecutionContext, task_4: dg.MaterializeResult
) -> dg.MaterializeResult:
    context.log.info(
        f"Running task 5... Consuming data from task_4 (wait_time: {task_4['wait_time']})"
    )
    task = Task(id="5", name="Task 5", description="Task 5 description")
    result = task.run()
    result_path = TMP_DIR / "results" / "5.txt"
    result_data = result_path.read_text() if result_path.exists() else ""
    data = {
        "task_id": task.id,
        "result": result_data,
        "wait_time": task.wait_time,
        "status": "success" if result else "failed",
        "upstream": task_4,
    }
    context.log.info(f"Task 5 completed: {data}")
    return dg.MaterializeResult(
        metadata={
            "task_id": task.id,
            "task_name": task.name,
            "wait_time": task.wait_time,
            "status": data["status"],
            "result_path": str(result_path),
        },
        value=data,
    )


@dg.asset(description="Task 6 consuming data from task_4 and task_5")
def task_6(
    context: dg.AssetExecutionContext,
    task_4: dg.MaterializeResult,
    task_5: dg.MaterializeResult,
) -> dg.MaterializeResult:
    context.log.info(
        f"Running task 6... Consuming data from task_4 (wait_time: {task_4['wait_time']}) and task_5 (wait_time: {task_5['wait_time']})"
    )
    task = Task(id="6", name="Task 6", description="Task 6 description")
    result = task.run()
    result_path = TMP_DIR / "results" / "6.txt"
    result_data = result_path.read_text() if result_path.exists() else ""
    combined_result = f"{task_4['result']} + {task_5['result']} -> {result_data}"
    data = {
        "task_id": task.id,
        "result": combined_result,
        "wait_time": task.wait_time,
        "result_path": str(result_path),
        "status": "success" if result else "failed",
        "upstream": {"task_4": task_4, "task_5": task_5},
    }
    return dg.MaterializeResult(
        metadata={
            "task_id": task.id,
            "task_name": task.name,
            "wait_time": task.wait_time,
            "status": data["status"],
            "result_path": str(result_path),
            "upstream_tasks": ["task_4", "task_5"],
            "upstream_wait_times": [task_4["wait_time"], task_5["wait_time"]],
            "total_upstream_wait_time": task_4["wait_time"] + task_5["wait_time"],
        },
        value=data,
    )


@dg.asset_check(
    asset=task_6, description="Check if task_6 has properly written the result"
)
def task_6_check(
    context: dg.AssetCheckExecutionContext, task_6: dg.MaterializeResult
) -> dg.AssetCheckResult:
    context.log.info(f"Checking task 6 {task_6}...")
    if Path(task_6["result_path"]).exists():
        return dg.AssetCheckResult(
            metadata={
                "task_id": task_6["task_id"],
                "success": True,
            },
            passed=True,
        )
    else:
        return dg.AssetCheckResult(
            metadata={
                "task_id": task_6["task_id"],
                "success": False,
            },
            passed=False,
        )
