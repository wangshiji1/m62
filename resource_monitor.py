import asyncio
import logging
import os
from collections import deque
from datetime import datetime
from typing import Any, Optional

import psutil

import config
from database import async_session
from models import ResourceMetric

logger = logging.getLogger(__name__)

_current_process = psutil.Process(os.getpid())
_metric_history: deque = deque(maxlen=config.RESOURCE_MONITOR_HISTORY_SIZE)
_running_tasks_metrics: dict[str, dict[str, Any]] = {}
_monitor_task: Optional[asyncio.Task] = None


def get_system_resources() -> dict:
    cpu_percent = psutil.cpu_percent(interval=None)
    memory = psutil.virtual_memory()

    thread_count = 0
    try:
        for p in psutil.process_iter(["pid", "num_threads"]):
            try:
                if p.is_running():
                    thread_count += p.info.get("num_threads", 0)
            except (psutil.NoSuchProcess, psutil.AccessDenied):
                continue
    except Exception:
        pass

    return {
        "cpu_count": psutil.cpu_count(logical=True) or 0,
        "cpu_percent": cpu_percent,
        "memory_total_mb": memory.total / (1024 * 1024),
        "memory_used_mb": memory.used / (1024 * 1024),
        "memory_percent": memory.percent,
        "memory_free_mb": memory.available / (1024 * 1024),
        "process_count": len(psutil.pids()),
        "thread_count": thread_count,
        "timestamp": datetime.utcnow(),
    }


def get_process_resources() -> dict:
    try:
        with _current_process.oneshot():
            cpu_percent = _current_process.cpu_percent(interval=None)
            memory_info = _current_process.memory_info()
            memory_percent = _current_process.memory_percent()
            num_threads = _current_process.num_threads()
            num_children = len(_current_process.children(recursive=True))

        return {
            "cpu_percent": cpu_percent,
            "memory_rss_mb": memory_info.rss / (1024 * 1024),
            "memory_vms_mb": memory_info.vms / (1024 * 1024),
            "memory_percent": memory_percent,
            "num_threads": num_threads,
            "process_count": num_children + 1,
        }
    except Exception as e:
        logger.warning(f"Failed to get process resources: {e}")
        return {}


def start_tracking_task(task_id: str, execution_log_id: Optional[str] = None) -> None:
    _running_tasks_metrics[task_id] = {
        "execution_log_id": execution_log_id,
        "start_time": datetime.utcnow(),
        "metrics": [],
    }


def stop_tracking_task(task_id: str) -> dict:
    metrics = _running_tasks_metrics.pop(task_id, {})
    return metrics


def get_running_task_ids() -> list[str]:
    return list(_running_tasks_metrics.keys())


async def _collect_metrics() -> None:
    while True:
        try:
            if not config.RESOURCE_MONITOR_ENABLED:
                await asyncio.sleep(config.RESOURCE_MONITOR_INTERVAL_SECONDS)
                continue

            system_res = get_system_resources()
            process_res = get_process_resources()

            metric_data = {
                **process_res,
                "system_cpu_percent": system_res.get("cpu_percent"),
                "system_memory_percent": system_res.get("memory_percent"),
                "system_memory_used_mb": system_res.get("memory_used_mb"),
            }

            _metric_history.append({
                **metric_data,
                "created_at": system_res.get("timestamp"),
            })

            running_tasks = get_running_task_ids()
            async with async_session() as session:
                for task_id in running_tasks:
                    task_info = _running_tasks_metrics.get(task_id, {})
                    exec_log_id = task_info.get("execution_log_id")

                    metric = ResourceMetric(
                        task_id=task_id,
                        execution_log_id=exec_log_id,
                        **metric_data,
                    )
                    session.add(metric)

                if running_tasks:
                    await session.commit()

        except Exception as e:
            logger.error(f"Error collecting metrics: {e}")

        await asyncio.sleep(config.RESOURCE_MONITOR_INTERVAL_SECONDS)


async def start_resource_monitor() -> None:
    global _monitor_task
    if _monitor_task is None and config.RESOURCE_MONITOR_ENABLED:
        _current_process.cpu_percent(interval=None)
        psutil.cpu_percent(interval=None)
        _monitor_task = asyncio.create_task(_collect_metrics())
        logger.info("Resource monitor started")


async def stop_resource_monitor() -> None:
    global _monitor_task
    if _monitor_task:
        _monitor_task.cancel()
        try:
            await _monitor_task
        except asyncio.CancelledError:
            pass
        _monitor_task = None
        logger.info("Resource monitor stopped")


def get_recent_metrics(limit: int = 50) -> list[dict]:
    return list(_metric_history)[-limit:]


async def aggregate_task_metrics(task_id: str, start_time: Optional[datetime] = None, end_time: Optional[datetime] = None) -> dict:
    async with async_session() as session:
        from sqlalchemy import select, func, and_

        query = select(
            func.avg(ResourceMetric.cpu_percent),
            func.max(ResourceMetric.cpu_percent),
            func.avg(ResourceMetric.memory_rss_mb),
            func.max(ResourceMetric.memory_rss_mb),
            func.count(ResourceMetric.id),
            func.max(ResourceMetric.created_at),
        ).where(ResourceMetric.task_id == task_id)

        if start_time:
            query = query.where(ResourceMetric.created_at >= start_time)
        if end_time:
            query = query.where(ResourceMetric.created_at <= end_time)

        result = await session.execute(query)
        row = result.first()

        return {
            "avg_cpu_percent": row[0] or 0,
            "max_cpu_percent": row[1] or 0,
            "avg_memory_mb": row[2] or 0,
            "max_memory_mb": row[3] or 0,
            "sample_count": row[4] or 0,
            "last_sample_at": row[5],
        }
