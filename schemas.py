from datetime import datetime
from pydantic import BaseModel, Field, field_validator
from typing import Optional, Any


class TaskCreateRequest(BaseModel):
    name: str = Field(..., min_length=1, max_length=128)
    description: str = ""
    business_line: str = Field(..., min_length=1, max_length=64)
    group_name: Optional[str] = Field(None, max_length=64)

    schedule_type: str = Field(..., pattern="^(cron|interval|manual|dependent)$")
    cron_expression: Optional[str] = None
    interval_seconds: Optional[int] = Field(None, ge=1)

    executor_url: str = Field(..., min_length=1, max_length=512)
    executor_method: str = "POST"
    executor_headers: Optional[str] = None
    executor_payload: Optional[str] = None

    shard_count: int = Field(1, ge=1, le=100)
    shard_param_key: Optional[str] = None

    retry_max_attempts: int = Field(3, ge=0, le=10)
    retry_interval_seconds: int = Field(30, ge=1)

    timeout_seconds: int = Field(300, ge=1, le=86400)
    priority: int = Field(0, ge=-10, le=10)
    tags: Optional[dict] = None

    @field_validator("cron_expression")
    @classmethod
    def validate_cron(cls, v, info):
        if info.data.get("schedule_type") == "cron" and not v:
            raise ValueError("cron_expression is required when schedule_type is 'cron'")
        return v

    @field_validator("interval_seconds")
    @classmethod
    def validate_interval(cls, v, info):
        if info.data.get("schedule_type") == "interval" and not v:
            raise ValueError("interval_seconds is required when schedule_type is 'interval'")
        return v


class TaskUpdateRequest(BaseModel):
    name: Optional[str] = Field(None, min_length=1, max_length=128)
    description: Optional[str] = None
    group_name: Optional[str] = Field(None, max_length=64)
    schedule_type: Optional[str] = Field(None, pattern="^(cron|interval|manual|dependent)$")
    cron_expression: Optional[str] = None
    interval_seconds: Optional[int] = Field(None, ge=1)
    executor_url: Optional[str] = Field(None, min_length=1, max_length=512)
    executor_method: Optional[str] = None
    executor_headers: Optional[str] = None
    executor_payload: Optional[str] = None
    shard_count: Optional[int] = Field(None, ge=1, le=100)
    shard_param_key: Optional[str] = None
    retry_max_attempts: Optional[int] = Field(None, ge=0, le=10)
    retry_interval_seconds: Optional[int] = Field(None, ge=1)
    timeout_seconds: Optional[int] = Field(None, ge=1, le=86400)
    priority: Optional[int] = Field(None, ge=-10, le=10)
    tags: Optional[dict] = None


class TaskResponse(BaseModel):
    id: str
    name: str
    description: str
    business_line: str
    group_name: Optional[str]
    schedule_type: str
    cron_expression: Optional[str]
    interval_seconds: Optional[int]
    executor_url: str
    executor_method: str
    executor_headers: Optional[str]
    executor_payload: Optional[str]
    shard_count: int
    shard_param_key: Optional[str]
    retry_max_attempts: int
    retry_interval_seconds: int
    timeout_seconds: int
    priority: int
    tags: Optional[dict]
    enabled: bool
    created_at: datetime
    updated_at: datetime

    model_config = {"from_attributes": True}


class ExecutionLogResponse(BaseModel):
    id: str
    task_id: str
    task_name: str
    business_line: str
    workflow_execution_id: Optional[str]
    workflow_task_index: Optional[int]
    shard_index: int
    shard_total: int
    status: str
    attempt: int
    started_at: Optional[datetime]
    finished_at: Optional[datetime]
    result_code: Optional[int]
    result_message: Optional[str]
    result_body: Optional[str]
    created_at: datetime

    model_config = {"from_attributes": True}


class ExecutionLogQuery(BaseModel):
    task_id: Optional[str] = None
    business_line: Optional[str] = None
    status: Optional[str] = None
    start_time: Optional[datetime] = None
    end_time: Optional[datetime] = None
    page: int = Field(1, ge=1)
    page_size: int = Field(20, ge=1, le=100)


class ApiResponse(BaseModel):
    code: int = 0
    message: str = "ok"
    data: Optional[dict | list] = None


class ResourceMetricResponse(BaseModel):
    id: str
    task_id: Optional[str]
    execution_log_id: Optional[str]
    cpu_percent: Optional[float]
    memory_rss_mb: Optional[float]
    memory_vms_mb: Optional[float]
    memory_percent: Optional[float]
    num_threads: Optional[int]
    process_count: Optional[int]
    system_cpu_percent: Optional[float]
    system_memory_percent: Optional[float]
    system_memory_used_mb: Optional[float]
    created_at: datetime

    model_config = {"from_attributes": True}


class ResourceMetricQuery(BaseModel):
    task_id: Optional[str] = None
    execution_log_id: Optional[str] = None
    start_time: Optional[datetime] = None
    end_time: Optional[datetime] = None
    page: int = Field(1, ge=1)
    page_size: int = Field(20, ge=1, le=100)


class TaskDependencyCreateRequest(BaseModel):
    upstream_task_id: str
    downstream_task_id: str
    dependency_type: str = Field("success", pattern="^(success|completion|failure)$")


class TaskDependencyResponse(BaseModel):
    id: str
    upstream_task_id: str
    downstream_task_id: str
    dependency_type: str
    created_at: datetime

    model_config = {"from_attributes": True}


class TaskGroupCreateRequest(BaseModel):
    name: str = Field(..., min_length=1, max_length=128)
    business_line: str = Field(..., min_length=1, max_length=64)
    description: str = ""
    color: Optional[str] = Field(None, max_length=16)


class TaskGroupUpdateRequest(BaseModel):
    name: Optional[str] = Field(None, min_length=1, max_length=128)
    description: Optional[str] = None
    color: Optional[str] = Field(None, max_length=16)


class TaskGroupResponse(BaseModel):
    id: str
    name: str
    business_line: str
    description: str
    color: Optional[str]
    created_at: datetime
    updated_at: datetime

    model_config = {"from_attributes": True}


class BatchTaskOperationRequest(BaseModel):
    task_ids: list[str]
    operation: str = Field(..., pattern="^(enable|disable|delete|trigger|reset_circuit)$")


class SerialWorkflowCreateRequest(BaseModel):
    name: str = Field(..., min_length=1, max_length=128)
    description: str = ""
    business_line: str = Field(..., min_length=1, max_length=64)
    task_order: list[dict] = Field(..., min_length=2)
    enabled: bool = True


class SerialWorkflowUpdateRequest(BaseModel):
    name: Optional[str] = Field(None, min_length=1, max_length=128)
    description: Optional[str] = None
    task_order: Optional[list[dict]] = Field(None, min_length=2)
    enabled: Optional[bool] = None


class SerialWorkflowResponse(BaseModel):
    id: str
    name: str
    description: str
    business_line: str
    task_order: list[dict]
    enabled: bool
    created_at: datetime
    updated_at: datetime

    model_config = {"from_attributes": True}


class SerialWorkflowExecutionResponse(BaseModel):
    id: str
    workflow_id: str
    status: str
    current_task_index: int
    total_tasks: int
    started_at: Optional[datetime]
    finished_at: Optional[datetime]
    result_message: Optional[str]
    created_at: datetime

    model_config = {"from_attributes": True}


class SystemResourceSummary(BaseModel):
    cpu_count: int
    cpu_percent: float
    memory_total_mb: float
    memory_used_mb: float
    memory_percent: float
    memory_free_mb: float
    process_count: int
    thread_count: int
    timestamp: datetime


class TaskResourceStats(BaseModel):
    task_id: str
    task_name: str
    avg_cpu_percent: float
    max_cpu_percent: float
    avg_memory_mb: float
    max_memory_mb: float
    execution_count: int
    last_execution_at: Optional[datetime]

