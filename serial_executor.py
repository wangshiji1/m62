import asyncio
import logging
import time
from datetime import datetime
from typing import Any, Optional

import config
from database import async_session
from models import SerialWorkflow, SerialWorkflowExecution, ExecutionLog, TaskConfig

logger = logging.getLogger(__name__)

_running_workflows: dict[str, SerialWorkflowExecution] = {}


def _validate_workflow_tasks(task_order: list[dict]) -> tuple[bool, str]:
    task_ids = [item.get("task_id") for item in task_order]

    if not all(task_ids):
        return False, "Each task in workflow must have a task_id"

    if len(task_ids) != len(set(task_ids)):
        return False, "Duplicate task_ids in workflow"

    return True, ""


async def validate_workflow(task_order: list[dict]) -> tuple[bool, str]:
    valid, msg = _validate_workflow_tasks(task_order)
    if not valid:
        return False, msg

    task_ids = [item["task_id"] for item in task_order]

    async with async_session() as session:
        from sqlalchemy import select

        query = select(TaskConfig.id, TaskConfig.name, TaskConfig.enabled).where(
            TaskConfig.id.in_(task_ids)
        )
        result = await session.execute(query)
        found = {row[0]: row for row in result.all()}

        for task_id in task_ids:
            if task_id not in found:
                return False, f"Task {task_id} does not exist"

            if not found[task_id][2]:
                return False, f"Task {found[task_id][1]} ({task_id}) is disabled"

    return True, ""


async def _run_single_task(
    workflow_id: str,
    workflow_exec_id: str,
    task_index: int,
    task_id: str,
    task_config: dict,
) -> tuple[bool, str, Optional[list[str]]]:
    from scheduler_engine import run_task

    async with async_session() as session:
        task = await session.get(TaskConfig, task_id)
        if not task:
            return False, f"Task {task_id} not found", None

        log_ids = await run_task(
            task,
            override_payload=task_config.get("payload_override"),
            workflow_execution_id=workflow_exec_id,
            workflow_task_index=task_index,
        )

        timeout = task_config.get("timeout_seconds") or task.timeout_seconds or 300
        start_time = time.monotonic()

        while time.monotonic() - start_time < timeout:
            await asyncio.sleep(2)
            session.expire_all()

            success_count = 0
            completed_count = 0
            for log_id in log_ids:
                log = await session.get(ExecutionLog, log_id)
                if not log:
                    continue
                if log.status == "success":
                    success_count += 1
                if log.status in ["success", "failed", "circuit_open"]:
                    completed_count += 1

            if completed_count == len(log_ids):
                if success_count == len(log_ids):
                    return True, "", log_ids
                else:
                    return False, f"Task {task.name} failed or partial failure", log_ids

        return False, f"Task {task.name} timed out after {timeout}s", log_ids


async def execute_workflow(workflow_id: str) -> str:
    async with async_session() as session:
        workflow = await session.get(SerialWorkflow, workflow_id)
        if not workflow:
            raise ValueError(f"Workflow {workflow_id} not found")
        if not workflow.enabled:
            raise ValueError(f"Workflow {workflow.name} is disabled")

        task_order = workflow.task_order if isinstance(workflow.task_order, list) else []
        if len(task_order) < 2:
            raise ValueError(f"Workflow must have at least 2 tasks, got {len(task_order)}")

        exec_record = SerialWorkflowExecution(
            workflow_id=workflow_id,
            status="running",
            current_task_index=0,
            total_tasks=len(task_order),
            started_at=datetime.utcnow(),
        )
        session.add(exec_record)
        await session.commit()

        _running_workflows[exec_record.id] = exec_record

    try:
        timeout = config.SERIAL_EXECUTION_TIMEOUT_SECONDS
        start_time = time.monotonic()

        for idx, task_item in enumerate(task_order):
            if time.monotonic() - start_time >= timeout:
                await _update_workflow_status(
                    exec_record.id, "failed",
                    result_message=f"Workflow timed out after {timeout}s"
                )
                break

            task_id = task_item.get("task_id")

            async with async_session() as session:
                session.expire_all()
                exec_record = await session.get(SerialWorkflowExecution, exec_record.id)
                if exec_record and exec_record.status == "cancelled":
                    break
                if exec_record:
                    exec_record.current_task_index = idx
                    await session.commit()

            success, msg, _ = await _run_single_task(
                workflow_id, exec_record.id, idx, task_id, task_item
            )

            if not success:
                failure_mode = task_item.get("on_failure", "stop")
                if failure_mode == "continue":
                    logger.warning(f"Task {idx} ({task_id}) failed but continuing: {msg}")
                    continue
                else:
                    await _update_workflow_status(
                        exec_record.id, "failed",
                        result_message=f"Task {idx} ({task_id}) failed: {msg}"
                    )
                    break

        else:
            await _update_workflow_status(exec_record.id, "success")

    except Exception as e:
        logger.exception(f"Workflow execution failed: {e}")
        await _update_workflow_status(
            exec_record.id, "failed",
            result_message=str(e)
        )
    finally:
        _running_workflows.pop(exec_record.id, None)

    return exec_record.id


async def _update_workflow_status(
    exec_id: str,
    status: str,
    result_message: Optional[str] = None,
) -> None:
    async with async_session() as session:
        exec_record = await session.get(SerialWorkflowExecution, exec_id)
        if exec_record:
            exec_record.status = status
            if result_message:
                exec_record.result_message = result_message
            if status in ["success", "failed", "cancelled"]:
                exec_record.finished_at = datetime.utcnow()
            await session.commit()


async def cancel_workflow_execution(exec_id: str) -> None:
    await _update_workflow_status(exec_id, "cancelled", result_message="Cancelled by user")


def get_running_workflows() -> list[str]:
    return list(_running_workflows.keys())


async def check_dependencies_and_run(task_id: str) -> bool:
    async with async_session() as session:
        from sqlalchemy import select

        task = await session.get(TaskConfig, task_id)
        if not task or not task.enabled:
            return False

        deps_query = select(
            TaskConfig, TaskDependency
        ).join(
            TaskDependency, TaskDependency.upstream_task_id == TaskConfig.id
        ).where(
            TaskDependency.downstream_task_id == task_id
        )

        result = await session.execute(deps_query)
        dependencies = result.all()

        if not dependencies:
            return True

        for upstream_task, dep in dependencies:
            latest_log_query = select(ExecutionLog).where(
                ExecutionLog.task_id == upstream_task.id
            ).order_by(ExecutionLog.created_at.desc()).limit(1)

            log_result = await session.execute(latest_log_query)
            latest_log = log_result.scalar_one_or_none()

            if not latest_log:
                logger.info(f"Dependency {upstream_task.name} has not run yet, skipping {task.name}")
                return False

            if dep.dependency_type == "success" and latest_log.status != "success":
                logger.info(f"Dependency {upstream_task.name} did not succeed (status={latest_log.status}), skipping {task.name}")
                return False
            elif dep.dependency_type == "failure" and latest_log.status != "failed":
                logger.info(f"Dependency {upstream_task.name} did not fail (status={latest_log.status}), skipping {task.name}")
                return False

        logger.info(f"All dependencies satisfied for {task.name}, executing")
        return True
