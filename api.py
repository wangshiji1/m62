import json
from datetime import datetime
from typing import Optional

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy import select, func, and_
from sqlalchemy.ext.asyncio import AsyncSession

from database import get_session
from models import (
    TaskConfig,
    ExecutionLog,
    TaskDependency,
    TaskGroup,
    ResourceMetric,
    SerialWorkflow,
    SerialWorkflowExecution,
)
from schemas import (
    TaskCreateRequest,
    TaskUpdateRequest,
    TaskResponse,
    ExecutionLogResponse,
    ExecutionLogQuery,
    ApiResponse,
    TaskDependencyCreateRequest,
    TaskDependencyResponse,
    TaskGroupCreateRequest,
    TaskGroupUpdateRequest,
    TaskGroupResponse,
    BatchTaskOperationRequest,
    SerialWorkflowCreateRequest,
    SerialWorkflowUpdateRequest,
    SerialWorkflowResponse,
    SerialWorkflowExecutionResponse,
    ResourceMetricResponse,
    SystemResourceSummary,
)
from scheduler_engine import (
    add_task_to_scheduler,
    remove_task_from_scheduler,
    run_task,
    _circuit_breakers,
)
from retry_circuit import CircuitBreaker
from resource_monitor import (
    get_system_resources,
    get_recent_metrics,
    aggregate_task_metrics,
)
from serial_executor import (
    execute_workflow,
    validate_workflow,
    get_running_workflows,
    cancel_workflow_execution,
)

router = APIRouter(prefix="/api/v1", tags=["scheduler"])


@router.post("/tasks", response_model=ApiResponse)
async def create_task(req: TaskCreateRequest, session: AsyncSession = Depends(get_session)):
    task = TaskConfig(
        name=req.name,
        description=req.description,
        business_line=req.business_line,
        group_name=req.group_name,
        schedule_type=req.schedule_type,
        cron_expression=req.cron_expression,
        interval_seconds=req.interval_seconds,
        executor_url=req.executor_url,
        executor_method=req.executor_method,
        executor_headers=req.executor_headers,
        executor_payload=req.executor_payload,
        shard_count=req.shard_count,
        shard_param_key=req.shard_param_key,
        retry_max_attempts=req.retry_max_attempts,
        retry_interval_seconds=req.retry_interval_seconds,
        timeout_seconds=req.timeout_seconds,
        priority=req.priority,
        tags=req.tags,
    )
    session.add(task)
    await session.commit()
    await session.refresh(task)

    if task.enabled and task.schedule_type not in ["manual", "dependent"]:
        await add_task_to_scheduler(task)

    return ApiResponse(data=TaskResponse.model_validate(task).model_dump())


@router.get("/tasks", response_model=ApiResponse)
async def list_tasks(
    business_line: Optional[str] = Query(None),
    group_name: Optional[str] = Query(None),
    enabled: Optional[bool] = Query(None),
    page: int = Query(1, ge=1),
    page_size: int = Query(20, ge=1, le=100),
    session: AsyncSession = Depends(get_session),
):
    query = select(TaskConfig)
    count_query = select(func.count()).select_from(TaskConfig)

    conditions = []
    if business_line:
        conditions.append(TaskConfig.business_line == business_line)
    if group_name:
        conditions.append(TaskConfig.group_name == group_name)
    if enabled is not None:
        conditions.append(TaskConfig.enabled == enabled)

    if conditions:
        query = query.where(and_(*conditions))
        count_query = count_query.where(and_(*conditions))

    total_result = await session.execute(count_query)
    total = total_result.scalar()

    query = query.order_by(TaskConfig.created_at.desc())
    query = query.offset((page - 1) * page_size).limit(page_size)
    result = await session.execute(query)
    tasks = result.scalars().all()

    return ApiResponse(data={
        "total": total,
        "page": page,
        "page_size": page_size,
        "items": [TaskResponse.model_validate(t).model_dump() for t in tasks],
    })


@router.get("/tasks/{task_id}", response_model=ApiResponse)
async def get_task(task_id: str, session: AsyncSession = Depends(get_session)):
    task = await session.get(TaskConfig, task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")
    return ApiResponse(data=TaskResponse.model_validate(task).model_dump())


@router.put("/tasks/{task_id}", response_model=ApiResponse)
async def update_task(task_id: str, req: TaskUpdateRequest, session: AsyncSession = Depends(get_session)):
    task = await session.get(TaskConfig, task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")

    update_data = req.model_dump(exclude_unset=True)
    for key, value in update_data.items():
        setattr(task, key, value)
    task.updated_at = datetime.utcnow()
    await session.commit()
    await session.refresh(task)

    await remove_task_from_scheduler(task.id)
    if task.enabled and task.schedule_type not in ["manual", "dependent"]:
        await add_task_to_scheduler(task)

    return ApiResponse(data=TaskResponse.model_validate(task).model_dump())


@router.delete("/tasks/{task_id}", response_model=ApiResponse)
async def delete_task(task_id: str, session: AsyncSession = Depends(get_session)):
    task = await session.get(TaskConfig, task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")

    await remove_task_from_scheduler(task.id)
    await session.delete(task)
    await session.commit()
    return ApiResponse(message="Task deleted")


@router.post("/tasks/{task_id}/enable", response_model=ApiResponse)
async def enable_task(task_id: str, session: AsyncSession = Depends(get_session)):
    task = await session.get(TaskConfig, task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")
    task.enabled = True
    task.updated_at = datetime.utcnow()
    await session.commit()
    await session.refresh(task)
    if task.schedule_type not in ["manual", "dependent"]:
        await add_task_to_scheduler(task)
    return ApiResponse(data=TaskResponse.model_validate(task).model_dump())


@router.post("/tasks/{task_id}/disable", response_model=ApiResponse)
async def disable_task(task_id: str, session: AsyncSession = Depends(get_session)):
    task = await session.get(TaskConfig, task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")
    task.enabled = False
    task.updated_at = datetime.utcnow()
    await session.commit()
    await session.refresh(task)
    await remove_task_from_scheduler(task.id)
    return ApiResponse(data=TaskResponse.model_validate(task).model_dump())


@router.post("/tasks/{task_id}/trigger", response_model=ApiResponse)
async def trigger_task(task_id: str, session: AsyncSession = Depends(get_session)):
    task = await session.get(TaskConfig, task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")
    import asyncio
    asyncio.create_task(run_task(task))
    return ApiResponse(message="Task triggered")


@router.get("/tasks/{task_id}/circuit-breaker", response_model=ApiResponse)
async def get_circuit_breaker_status(task_id: str, session: AsyncSession = Depends(get_session)):
    task = await session.get(TaskConfig, task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")
    cb = _circuit_breakers.get(task_id)
    if cb:
        return ApiResponse(data={
            "state": cb.get_state(),
            "failure_count": cb.failure_count,
            "success_count": cb.success_count,
        })
    return ApiResponse(data={"state": "closed", "failure_count": 0, "success_count": 0})


@router.post("/tasks/{task_id}/circuit-breaker/reset", response_model=ApiResponse)
async def reset_circuit_breaker(task_id: str, session: AsyncSession = Depends(get_session)):
    task = await session.get(TaskConfig, task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")
    cb = _circuit_breakers.get(task_id)
    if cb:
        cb.reset()
    return ApiResponse(message="Circuit breaker reset")


@router.get("/execution-logs", response_model=ApiResponse)
async def query_execution_logs(
    task_id: Optional[str] = Query(None),
    business_line: Optional[str] = Query(None),
    workflow_execution_id: Optional[str] = Query(None),
    status: Optional[str] = Query(None),
    start_time: Optional[datetime] = Query(None),
    end_time: Optional[datetime] = Query(None),
    page: int = Query(1, ge=1),
    page_size: int = Query(20, ge=1, le=100),
    session: AsyncSession = Depends(get_session),
):
    query = select(ExecutionLog)
    count_query = select(func.count()).select_from(ExecutionLog)

    conditions = []
    if task_id:
        conditions.append(ExecutionLog.task_id == task_id)
    if business_line:
        conditions.append(ExecutionLog.business_line == business_line)
    if workflow_execution_id:
        conditions.append(ExecutionLog.workflow_execution_id == workflow_execution_id)
    if status:
        conditions.append(ExecutionLog.status == status)
    if start_time:
        conditions.append(ExecutionLog.created_at >= start_time)
    if end_time:
        conditions.append(ExecutionLog.created_at <= end_time)

    if conditions:
        query = query.where(and_(*conditions))
        count_query = count_query.where(and_(*conditions))

    total_result = await session.execute(count_query)
    total = total_result.scalar()

    query = query.order_by(ExecutionLog.created_at.desc())
    query = query.offset((page - 1) * page_size).limit(page_size)
    result = await session.execute(query)
    logs = result.scalars().all()

    return ApiResponse(data={
        "total": total,
        "page": page,
        "page_size": page_size,
        "items": [ExecutionLogResponse.model_validate(log).model_dump() for log in logs],
    })


@router.get("/execution-logs/{log_id}", response_model=ApiResponse)
async def get_execution_log(log_id: str, session: AsyncSession = Depends(get_session)):
    log = await session.get(ExecutionLog, log_id)
    if not log:
        raise HTTPException(status_code=404, detail="Execution log not found")
    return ApiResponse(data=ExecutionLogResponse.model_validate(log).model_dump())


@router.get("/business-lines", response_model=ApiResponse)
async def list_business_lines(session: AsyncSession = Depends(get_session)):
    result = await session.execute(
        select(TaskConfig.business_line).distinct()
    )
    lines = [row[0] for row in result.all()]
    return ApiResponse(data=lines)


# ============================================================
# Task Dependency Management
# ============================================================

@router.post("/task-dependencies", response_model=ApiResponse)
async def create_dependency(
    req: TaskDependencyCreateRequest,
    session: AsyncSession = Depends(get_session),
):
    upstream = await session.get(TaskConfig, req.upstream_task_id)
    downstream = await session.get(TaskConfig, req.downstream_task_id)

    if not upstream or not downstream:
        raise HTTPException(status_code=404, detail="One or both tasks not found")

    existing = await session.execute(
        select(TaskDependency).where(
            and_(
                TaskDependency.upstream_task_id == req.upstream_task_id,
                TaskDependency.downstream_task_id == req.downstream_task_id,
            )
        )
    )
    if existing.scalar_one_or_none():
        raise HTTPException(status_code=400, detail="Dependency already exists")

    dep = TaskDependency(
        upstream_task_id=req.upstream_task_id,
        downstream_task_id=req.downstream_task_id,
        dependency_type=req.dependency_type,
    )
    session.add(dep)
    await session.commit()
    await session.refresh(dep)

    return ApiResponse(data=TaskDependencyResponse.model_validate(dep).model_dump())


@router.get("/task-dependencies", response_model=ApiResponse)
async def list_dependencies(
    upstream_task_id: Optional[str] = Query(None),
    downstream_task_id: Optional[str] = Query(None),
    session: AsyncSession = Depends(get_session),
):
    query = select(TaskDependency)
    conditions = []
    if upstream_task_id:
        conditions.append(TaskDependency.upstream_task_id == upstream_task_id)
    if downstream_task_id:
        conditions.append(TaskDependency.downstream_task_id == downstream_task_id)
    if conditions:
        query = query.where(and_(*conditions))

    result = await session.execute(query)
    deps = result.scalars().all()
    return ApiResponse(data=[TaskDependencyResponse.model_validate(d).model_dump() for d in deps])


@router.delete("/task-dependencies/{dep_id}", response_model=ApiResponse)
async def delete_dependency(dep_id: str, session: AsyncSession = Depends(get_session)):
    dep = await session.get(TaskDependency, dep_id)
    if not dep:
        raise HTTPException(status_code=404, detail="Dependency not found")
    await session.delete(dep)
    await session.commit()
    return ApiResponse(message="Dependency deleted")


# ============================================================
# Task Group Management
# ============================================================

@router.post("/task-groups", response_model=ApiResponse)
async def create_group(
    req: TaskGroupCreateRequest,
    session: AsyncSession = Depends(get_session),
):
    existing = await session.execute(
        select(TaskGroup).where(TaskGroup.name == req.name)
    )
    if existing.scalar_one_or_none():
        raise HTTPException(status_code=400, detail="Group name already exists")

    group = TaskGroup(**req.model_dump())
    session.add(group)
    await session.commit()
    await session.refresh(group)

    return ApiResponse(data=TaskGroupResponse.model_validate(group).model_dump())


@router.get("/task-groups", response_model=ApiResponse)
async def list_groups(
    business_line: Optional[str] = Query(None),
    session: AsyncSession = Depends(get_session),
):
    query = select(TaskGroup)
    if business_line:
        query = query.where(TaskGroup.business_line == business_line)

    result = await session.execute(query)
    groups = result.scalars().all()
    return ApiResponse(data=[TaskGroupResponse.model_validate(g).model_dump() for g in groups])


@router.put("/task-groups/{group_id}", response_model=ApiResponse)
async def update_group(
    group_id: str,
    req: TaskGroupUpdateRequest,
    session: AsyncSession = Depends(get_session),
):
    group = await session.get(TaskGroup, group_id)
    if not group:
        raise HTTPException(status_code=404, detail="Group not found")

    update_data = req.model_dump(exclude_unset=True)
    for key, value in update_data.items():
        setattr(group, key, value)
    group.updated_at = datetime.utcnow()
    await session.commit()
    await session.refresh(group)

    return ApiResponse(data=TaskGroupResponse.model_validate(group).model_dump())


@router.delete("/task-groups/{group_id}", response_model=ApiResponse)
async def delete_group(group_id: str, session: AsyncSession = Depends(get_session)):
    group = await session.get(TaskGroup, group_id)
    if not group:
        raise HTTPException(status_code=404, detail="Group not found")

    await session.execute(
        TaskConfig.__table__.update().where(
            TaskConfig.group_name == group.name
        ).values(group_name=None)
    )

    await session.delete(group)
    await session.commit()
    return ApiResponse(message="Group deleted")


@router.post("/tasks/batch", response_model=ApiResponse)
async def batch_operation(
    req: BatchTaskOperationRequest,
    session: AsyncSession = Depends(get_session),
):
    import asyncio

    results = {"success": [], "failed": []}

    for task_id in req.task_ids:
        try:
            task = await session.get(TaskConfig, task_id)
            if not task:
                results["failed"].append(f"{task_id}: not found")
                continue

            if req.operation == "enable":
                task.enabled = True
                task.updated_at = datetime.utcnow()
                if task.schedule_type not in ["manual", "dependent"]:
                    await add_task_to_scheduler(task)
            elif req.operation == "disable":
                task.enabled = False
                task.updated_at = datetime.utcnow()
                await remove_task_from_scheduler(task.id)
            elif req.operation == "delete":
                await remove_task_from_scheduler(task.id)
                await session.delete(task)
            elif req.operation == "trigger":
                asyncio.create_task(run_task(task))
            elif req.operation == "reset_circuit":
                cb = _circuit_breakers.get(task_id)
                if cb:
                    cb.reset()

            results["success"].append(task_id)
        except Exception as e:
            results["failed"].append(f"{task_id}: {str(e)}")

    await session.commit()
    return ApiResponse(data=results)


# ============================================================
# Serial Workflow Management
# ============================================================

@router.post("/serial-workflows", response_model=ApiResponse)
async def create_workflow(
    req: SerialWorkflowCreateRequest,
    session: AsyncSession = Depends(get_session),
):
    valid, msg = await validate_workflow(req.task_order)
    if not valid:
        raise HTTPException(status_code=400, detail=msg)

    workflow = SerialWorkflow(**req.model_dump())
    session.add(workflow)
    await session.commit()
    await session.refresh(workflow)

    return ApiResponse(data=SerialWorkflowResponse.model_validate(workflow).model_dump())


@router.get("/serial-workflows", response_model=ApiResponse)
async def list_workflows(
    business_line: Optional[str] = Query(None),
    enabled: Optional[bool] = Query(None),
    session: AsyncSession = Depends(get_session),
):
    query = select(SerialWorkflow)
    conditions = []
    if business_line:
        conditions.append(SerialWorkflow.business_line == business_line)
    if enabled is not None:
        conditions.append(SerialWorkflow.enabled == enabled)
    if conditions:
        query = query.where(and_(*conditions))

    result = await session.execute(query)
    workflows = result.scalars().all()
    return ApiResponse(data=[SerialWorkflowResponse.model_validate(w).model_dump() for w in workflows])


@router.get("/serial-workflows/{workflow_id}", response_model=ApiResponse)
async def get_workflow(workflow_id: str, session: AsyncSession = Depends(get_session)):
    workflow = await session.get(SerialWorkflow, workflow_id)
    if not workflow:
        raise HTTPException(status_code=404, detail="Workflow not found")
    return ApiResponse(data=SerialWorkflowResponse.model_validate(workflow).model_dump())


@router.put("/serial-workflows/{workflow_id}", response_model=ApiResponse)
async def update_workflow(
    workflow_id: str,
    req: SerialWorkflowUpdateRequest,
    session: AsyncSession = Depends(get_session),
):
    workflow = await session.get(SerialWorkflow, workflow_id)
    if not workflow:
        raise HTTPException(status_code=404, detail="Workflow not found")

    if req.task_order is not None:
        valid, msg = await validate_workflow(req.task_order)
        if not valid:
            raise HTTPException(status_code=400, detail=msg)

    update_data = req.model_dump(exclude_unset=True)
    for key, value in update_data.items():
        setattr(workflow, key, value)
    workflow.updated_at = datetime.utcnow()
    await session.commit()
    await session.refresh(workflow)

    return ApiResponse(data=SerialWorkflowResponse.model_validate(workflow).model_dump())


@router.delete("/serial-workflows/{workflow_id}", response_model=ApiResponse)
async def delete_workflow(workflow_id: str, session: AsyncSession = Depends(get_session)):
    workflow = await session.get(SerialWorkflow, workflow_id)
    if not workflow:
        raise HTTPException(status_code=404, detail="Workflow not found")
    await session.delete(workflow)
    await session.commit()
    return ApiResponse(message="Workflow deleted")


@router.post("/serial-workflows/{workflow_id}/trigger", response_model=ApiResponse)
async def trigger_workflow(workflow_id: str, session: AsyncSession = Depends(get_session)):
    workflow = await session.get(SerialWorkflow, workflow_id)
    if not workflow:
        raise HTTPException(status_code=404, detail="Workflow not found")
    if not workflow.enabled:
        raise HTTPException(status_code=400, detail="Workflow is disabled")

    import asyncio
    asyncio.create_task(execute_workflow(workflow_id))
    return ApiResponse(message="Workflow triggered")


@router.get("/serial-workflows/{workflow_id}/executions", response_model=ApiResponse)
async def list_workflow_executions(
    workflow_id: str,
    status: Optional[str] = Query(None),
    page: int = Query(1, ge=1),
    page_size: int = Query(20, ge=1, le=100),
    session: AsyncSession = Depends(get_session),
):
    query = select(SerialWorkflowExecution).where(
        SerialWorkflowExecution.workflow_id == workflow_id
    ).order_by(SerialWorkflowExecution.created_at.desc())

    if status:
        query = query.where(SerialWorkflowExecution.status == status)

    count_query = select(func.count()).select_from(query.subquery())

    total_result = await session.execute(count_query)
    total = total_result.scalar()

    query = query.offset((page - 1) * page_size).limit(page_size)
    result = await session.execute(query)
    executions = result.scalars().all()

    return ApiResponse(data={
        "total": total,
        "page": page,
        "page_size": page_size,
        "items": [SerialWorkflowExecutionResponse.model_validate(e).model_dump() for e in executions],
    })


@router.get("/serial-workflows/executions/running", response_model=ApiResponse)
async def list_running_workflows():
    return ApiResponse(data={"running": get_running_workflows()})


@router.post("/serial-workflows/executions/{exec_id}/cancel", response_model=ApiResponse)
async def cancel_workflow(exec_id: str, session: AsyncSession = Depends(get_session)):
    await cancel_workflow_execution(exec_id)
    return ApiResponse(message="Workflow cancelled")


# ============================================================
# Resource Monitoring
# ============================================================

@router.get("/resources/system", response_model=SystemResourceSummary)
async def get_system_resource_summary():
    return SystemResourceSummary(**get_system_resources())


@router.get("/resources/metrics", response_model=ApiResponse)
async def query_resource_metrics(
    task_id: Optional[str] = Query(None),
    execution_log_id: Optional[str] = Query(None),
    start_time: Optional[datetime] = Query(None),
    end_time: Optional[datetime] = Query(None),
    page: int = Query(1, ge=1),
    page_size: int = Query(20, ge=1, le=100),
    session: AsyncSession = Depends(get_session),
):
    query = select(ResourceMetric)
    count_query = select(func.count()).select_from(ResourceMetric)

    conditions = []
    if task_id:
        conditions.append(ResourceMetric.task_id == task_id)
    if execution_log_id:
        conditions.append(ResourceMetric.execution_log_id == execution_log_id)
    if start_time:
        conditions.append(ResourceMetric.created_at >= start_time)
    if end_time:
        conditions.append(ResourceMetric.created_at <= end_time)

    if conditions:
        query = query.where(and_(*conditions))
        count_query = count_query.where(and_(*conditions))

    total_result = await session.execute(count_query)
    total = total_result.scalar()

    query = query.order_by(ResourceMetric.created_at.desc())
    query = query.offset((page - 1) * page_size).limit(page_size)
    result = await session.execute(query)
    metrics = result.scalars().all()

    return ApiResponse(data={
        "total": total,
        "page": page,
        "page_size": page_size,
        "items": [ResourceMetricResponse.model_validate(m).model_dump() for m in metrics],
    })


@router.get("/resources/tasks/{task_id}/stats", response_model=ApiResponse)
async def get_task_resource_stats(
    task_id: str,
    start_time: Optional[datetime] = Query(None),
    end_time: Optional[datetime] = Query(None),
    session: AsyncSession = Depends(get_session),
):
    task = await session.get(TaskConfig, task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")

    aggregation = await aggregate_task_metrics(task_id, start_time, end_time)

    log_count_result = await session.execute(
        select(func.count(ExecutionLog.id)).where(
            and_(
                ExecutionLog.task_id == task_id,
                ExecutionLog.status == "success",
            )
        )
    )
    execution_count = log_count_result.scalar() or 0

    last_exec_result = await session.execute(
        select(func.max(ExecutionLog.started_at)).where(
            ExecutionLog.task_id == task_id
        )
    )
    last_execution_at = last_exec_result.scalar()

    return ApiResponse(data={
        "task_id": task_id,
        "task_name": task.name,
        "avg_cpu_percent": round(aggregation.get("avg_cpu_percent", 0), 2),
        "max_cpu_percent": round(aggregation.get("max_cpu_percent", 0), 2),
        "avg_memory_mb": round(aggregation.get("avg_memory_mb", 0), 2),
        "max_memory_mb": round(aggregation.get("max_memory_mb", 0), 2),
        "execution_count": execution_count,
        "last_execution_at": last_execution_at,
        "sample_count": aggregation.get("sample_count", 0),
    })


@router.get("/resources/recent", response_model=ApiResponse)
async def get_recent_resource_history(limit: int = Query(50, ge=1, le=200)):
    return ApiResponse(data={"metrics": get_recent_metrics(limit)})
