import asyncio
import copy
import json
import logging
import random
import time
from datetime import datetime
from typing import Any, Optional

import httpx
import pytz
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.cron import CronTrigger
from apscheduler.triggers.interval import IntervalTrigger
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

import config
from database import async_session
from models import TaskConfig, ExecutionLog
from retry_circuit import CircuitBreaker, CircuitOpenError
from resource_monitor import start_tracking_task, stop_tracking_task

logger = logging.getLogger(__name__)

_scheduler: Optional[AsyncIOScheduler] = None
_circuit_breakers: dict[str, CircuitBreaker] = {}


def _get_circuit_breaker(task_id: str) -> CircuitBreaker:
    if task_id not in _circuit_breakers:
        _circuit_breakers[task_id] = CircuitBreaker(
            failure_threshold=config.CIRCUIT_BREAKER_FAILURE_THRESHOLD,
            recovery_timeout=config.CIRCUIT_BREAKER_RECOVERY_TIMEOUT,
        )
    return _circuit_breakers[task_id]


def _inject_shard_params(
    base_payload: dict,
    shard_param_key: Optional[str],
    shard_index: int,
    shard_total: int,
) -> dict:
    payload = copy.deepcopy(base_payload)
    if shard_total <= 1:
        return payload
    key = shard_param_key or "_shard"
    shard_from = (shard_index * 100) // shard_total
    shard_to = ((shard_index + 1) * 100) // shard_total
    payload[key] = {
        "shardIndex": shard_index,
        "shardTotal": shard_total,
        "shardFrom": shard_from,
        "shardTo": shard_to,
    }
    return payload


async def _execute_shard(
    task: TaskConfig,
    shard_index: int,
    shard_total: int,
    log_id: str,
) -> dict[str, Any]:
    cb = _get_circuit_breaker(task.id)
    if cb.is_open():
        async with async_session() as session:
            log = await session.get(ExecutionLog, log_id)
            if log:
                log.status = "circuit_open"
                log.result_message = f"Circuit breaker open for task {task.id}"
                log.finished_at = datetime.utcnow()
                await session.commit()
        raise CircuitOpenError(f"Circuit breaker is open for task {task.id}")

    payload = {}
    if task.executor_payload:
        try:
            payload = json.loads(task.executor_payload)
        except json.JSONDecodeError:
            payload = {"_raw": task.executor_payload}

    shard_injected = _inject_shard_params(payload, task.shard_param_key, shard_index, shard_total)

    headers = {"Content-Type": "application/json"}
    if task.executor_headers:
        try:
            headers.update(json.loads(task.executor_headers))
        except json.JSONDecodeError:
            pass

    async with async_session() as session:
        log = await session.get(ExecutionLog, log_id)
        if log:
            log.status = "running"
            log.started_at = datetime.utcnow()
            await session.commit()

    try:
        async with httpx.AsyncClient(timeout=120.0) as client:
            if task.executor_method.upper() == "POST":
                resp = await client.post(task.executor_url, json=shard_injected, headers=headers)
            else:
                resp = await client.get(task.executor_url, params=shard_injected, headers=headers)

        result_body = resp.text[:4096]
        async with async_session() as session:
            log = await session.get(ExecutionLog, log_id)
            if log:
                log.result_code = resp.status_code
                log.result_body = result_body
                if 200 <= resp.status_code < 300:
                    log.status = "success"
                    log.result_message = "OK"
                    cb.record_success()
                else:
                    log.status = "failed"
                    log.result_message = f"HTTP {resp.status_code}"
                    cb.record_failure()
                log.finished_at = datetime.utcnow()
                await session.commit()

        return {"status": "success" if 200 <= resp.status_code < 300 else "failed"}

    except Exception as e:
        cb.record_failure()
        async with async_session() as session:
            log = await session.get(ExecutionLog, log_id)
            if log:
                log.status = "failed"
                log.result_message = str(e)[:1024]
                log.finished_at = datetime.utcnow()
                await session.commit()
        return {"status": "failed", "error": str(e)}


async def _retry_shard(
    task: TaskConfig,
    shard_index: int,
    shard_total: int,
    log_id: str,
) -> None:
    cb = _get_circuit_breaker(task.id)
    max_total_seconds = config.MAX_RETRY_TOTAL_SECONDS
    retry_start = time.monotonic()
    consecutive_failures_in_loop = 0

    for attempt in range(1, task.retry_max_attempts + 1):
        elapsed = time.monotonic() - retry_start
        if elapsed >= max_total_seconds:
            async with async_session() as session:
                log = await session.get(ExecutionLog, log_id)
                if log and log.status not in ["success", "circuit_open"]:
                    log.status = "failed"
                    log.result_message = (log.result_message or "") + f" (retry timeout after {int(elapsed)}s)"
                    log.finished_at = datetime.utcnow()
                    await session.commit()
            return

        await asyncio.sleep(task.retry_interval_seconds * attempt)

        if cb.is_open():
            async with async_session() as session:
                log = await session.get(ExecutionLog, log_id)
                if log and log.status != "success":
                    log.status = "circuit_open"
                    log.result_message = (log.result_message or "") + " (circuit open, retry aborted)"
                    log.finished_at = datetime.utcnow()
                    await session.commit()
            return

        async with async_session() as session:
            log = await session.get(ExecutionLog, log_id)
            if not log or log.status == "success":
                return
            if log.status == "circuit_open":
                return
            log.status = "retrying"
            log.attempt = attempt + 1
            await session.commit()

        try:
            result = await _execute_shard(task, shard_index, shard_total, log_id)
            if result.get("status") == "success":
                return
            consecutive_failures_in_loop += 1
            if consecutive_failures_in_loop >= cb.failure_threshold:
                cb.record_failure()
                cb.record_failure()
                cb.record_failure()
        except CircuitOpenError:
            return
        except Exception as e:
            logger.warning(f"Retry attempt {attempt} failed for task {task.id} shard {shard_index}: {e}")
            consecutive_failures_in_loop += 1
            if consecutive_failures_in_loop >= cb.failure_threshold:
                cb.record_failure()
                cb.record_failure()
                cb.record_failure()
            if attempt == task.retry_max_attempts:
                break

    async with async_session() as session:
        log = await session.get(ExecutionLog, log_id)
        if log and log.status not in ["success", "circuit_open"]:
            log.status = "failed"
            log.result_message = (log.result_message or "") + " (exhausted retries)"
            log.finished_at = datetime.utcnow()
            await session.commit()


async def run_task(
    task: TaskConfig,
    override_payload: Optional[dict] = None,
    workflow_execution_id: Optional[str] = None,
    workflow_task_index: Optional[int] = None,
) -> list[str]:
    if task.schedule_type == "dependent":
        from serial_executor import check_dependencies_and_run
        can_run = await check_dependencies_and_run(task.id)
        if not can_run:
            logger.info(f"Task {task.name} dependencies not satisfied, skipping")
            return []

    shard_total = task.shard_count
    log_ids: list[str] = []

    async with async_session() as session:
        for shard_index in range(shard_total):
            log_id = ExecutionLog.id.default.arg()
            log = ExecutionLog(
                id=log_id,
                task_id=task.id,
                task_name=task.name,
                business_line=task.business_line,
                workflow_execution_id=workflow_execution_id,
                workflow_task_index=workflow_task_index,
                shard_index=shard_index,
                shard_total=shard_total,
                status="pending",
                attempt=1,
            )
            if override_payload and task.executor_payload is None:
                task.executor_payload = json.dumps(override_payload)
            session.add(log)
            log_ids.append(log_id)
        await session.commit()

    if config.RESOURCE_MONITOR_ENABLED:
        for log_id in log_ids:
            start_tracking_task(task.id, log_id)

    try:
        if shard_total == 1:
            result = await _execute_shard(task, 0, 1, log_ids[0])
            if result.get("status") == "failed" and task.retry_max_attempts > 0:
                await _retry_shard(task, 0, 1, log_ids[0])
        else:
            tasks = []
            for idx, log_id in enumerate(log_ids):
                tasks.append(_execute_shard(task, idx, shard_total, log_id))
            results = await asyncio.gather(*tasks, return_exceptions=True)

            for idx, (res, log_id) in enumerate(zip(results, log_ids)):
                is_failed = isinstance(res, Exception) or (isinstance(res, dict) and res.get("status") == "failed")
                if is_failed and task.retry_max_attempts > 0:
                    asyncio.create_task(_retry_shard(task, idx, shard_total, log_id))
    finally:
        if config.RESOURCE_MONITOR_ENABLED:
            stop_tracking_task(task.id)

    return log_ids


async def _scheduler_task_wrapper(task_id: str) -> None:
    async with async_session() as session:
        result = await session.execute(select(TaskConfig).where(TaskConfig.id == task_id))
        task = result.scalar_one_or_none()
        if not task or not task.enabled:
            return
    await run_task(task)


def _build_trigger(task: TaskConfig):
    tz = pytz.timezone(config.SCHEDULER_TIMEZONE)
    if task.schedule_type == "cron":
        parts = task.cron_expression.strip().split()
        if len(parts) == 5:
            return CronTrigger(
                minute=parts[0], hour=parts[1], day=parts[2], month=parts[3], day_of_week=parts[4],
                timezone=tz, jitter=3
            )
        elif len(parts) == 6:
            return CronTrigger(
                second=parts[0], minute=parts[1], hour=parts[2],
                day=parts[3], month=parts[4], day_of_week=parts[5],
                timezone=tz, jitter=3
            )
        raise ValueError(f"Invalid cron expression: {task.cron_expression}")
    elif task.schedule_type == "interval":
        jitter_val = min(task.interval_seconds // 10, 10)
        return IntervalTrigger(seconds=task.interval_seconds, timezone=tz, jitter=jitter_val)
    raise ValueError(f"Unknown schedule_type: {task.schedule_type}")


async def add_task_to_scheduler(task: TaskConfig) -> None:
    if not task.enabled:
        return
    if task.schedule_type in ["manual", "dependent"]:
        logger.info(f"Task [{task.name}]({task.id}) is {task.schedule_type}, not adding to scheduler")
        return
    trigger = _build_trigger(task)
    _scheduler.add_job(
        _scheduler_task_wrapper,
        trigger=trigger,
        id=f"task_{task.id}",
        args=[task.id],
        replace_existing=True,
    )
    logger.info(f"Task [{task.name}]({task.id}) added to scheduler, type={task.schedule_type}")


async def remove_task_from_scheduler(task_id: str) -> None:
    job_id = f"task_{task_id}"
    try:
        _scheduler.remove_job(job_id)
        logger.info(f"Task {task_id} removed from scheduler")
    except Exception:
        pass


def get_scheduler() -> AsyncIOScheduler:
    global _scheduler
    if _scheduler is None:
        _scheduler = AsyncIOScheduler(
            job_defaults=config.SCHEDULER_JOB_DEFAULTS,
            threadpool_maxsize=config.SCHEDULER_THREAD_POOL_SIZE,
            timezone=pytz.timezone(config.SCHEDULER_TIMEZONE),
        )
    return _scheduler


async def load_tasks_on_startup() -> None:
    async with async_session() as session:
        result = await session.execute(select(TaskConfig).where(TaskConfig.enabled == True))
        tasks = result.scalars().all()
        for task in tasks:
            await add_task_to_scheduler(task)
    logger.info(f"Loaded {len(tasks)} enabled tasks on startup")
