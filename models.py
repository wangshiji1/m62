import uuid
from datetime import datetime
from sqlalchemy import String, Integer, Text, DateTime, Boolean, Enum as SAEnum, ForeignKey, Index, Float, JSON
from sqlalchemy.orm import Mapped, mapped_column, relationship
from database import Base


class TaskConfig(Base):
    __tablename__ = "task_config"

    id: Mapped[str] = mapped_column(String(64), primary_key=True, default=lambda: uuid.uuid4().hex[:16])
    name: Mapped[str] = mapped_column(String(128), nullable=False)
    description: Mapped[str] = mapped_column(Text, default="")
    business_line: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    group_name: Mapped[str | None] = mapped_column(String(64), nullable=True, index=True)

    schedule_type: Mapped[str] = mapped_column(
        SAEnum("cron", "interval", "manual", "dependent", name="schedule_type_enum"), nullable=False
    )
    cron_expression: Mapped[str | None] = mapped_column(String(128), nullable=True)
    interval_seconds: Mapped[int | None] = mapped_column(Integer, nullable=True)

    executor_url: Mapped[str] = mapped_column(String(512), nullable=False)
    executor_method: Mapped[str] = mapped_column(String(16), default="POST")
    executor_headers: Mapped[str | None] = mapped_column(Text, nullable=True)
    executor_payload: Mapped[str | None] = mapped_column(Text, nullable=True)

    shard_count: Mapped[int] = mapped_column(Integer, default=1)
    shard_param_key: Mapped[str | None] = mapped_column(String(64), nullable=True)

    retry_max_attempts: Mapped[int] = mapped_column(Integer, default=3)
    retry_interval_seconds: Mapped[int] = mapped_column(Integer, default=30)

    timeout_seconds: Mapped[int] = mapped_column(Integer, default=300)

    priority: Mapped[int] = mapped_column(Integer, default=0)

    tags: Mapped[dict | None] = mapped_column(JSON, nullable=True)

    enabled: Mapped[bool] = mapped_column(Boolean, default=True)
    created_at: Mapped[datetime] = mapped_column(DateTime, default=datetime.utcnow)
    updated_at: Mapped[datetime] = mapped_column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)

    execution_logs: Mapped[list["ExecutionLog"]] = relationship(
        "ExecutionLog", back_populates="task", cascade="all, delete-orphan"
    )
    upstream_dependencies: Mapped[list["TaskDependency"]] = relationship(
        "TaskDependency",
        foreign_keys="TaskDependency.downstream_task_id",
        back_populates="downstream_task",
        cascade="all, delete-orphan",
    )
    downstream_dependencies: Mapped[list["TaskDependency"]] = relationship(
        "TaskDependency",
        foreign_keys="TaskDependency.upstream_task_id",
        back_populates="upstream_task",
        cascade="all, delete-orphan",
    )

    __table_args__ = (
        Index("idx_task_business_enabled", "business_line", "enabled"),
        Index("idx_task_group", "group_name"),
    )


class TaskDependency(Base):
    __tablename__ = "task_dependency"

    id: Mapped[str] = mapped_column(String(64), primary_key=True, default=lambda: uuid.uuid4().hex[:16])
    upstream_task_id: Mapped[str] = mapped_column(String(64), ForeignKey("task_config.id"), nullable=False, index=True)
    downstream_task_id: Mapped[str] = mapped_column(String(64), ForeignKey("task_config.id"), nullable=False, index=True)

    dependency_type: Mapped[str] = mapped_column(
        SAEnum("success", "completion", "failure", name="dep_type_enum"),
        default="success",
    )

    created_at: Mapped[datetime] = mapped_column(DateTime, default=datetime.utcnow)

    upstream_task: Mapped["TaskConfig"] = relationship(
        "TaskConfig",
        foreign_keys=[upstream_task_id],
        back_populates="downstream_dependencies",
    )
    downstream_task: Mapped["TaskConfig"] = relationship(
        "TaskConfig",
        foreign_keys=[downstream_task_id],
        back_populates="upstream_dependencies",
    )

    __table_args__ = (
        Index("idx_dep_upstream", "upstream_task_id"),
        Index("idx_dep_downstream", "downstream_task_id"),
        Index("idx_dep_pair", "upstream_task_id", "downstream_task_id", unique=True),
    )


class ResourceMetric(Base):
    __tablename__ = "resource_metric"

    id: Mapped[str] = mapped_column(String(64), primary_key=True, default=lambda: uuid.uuid4().hex[:16])
    task_id: Mapped[str | None] = mapped_column(String(64), ForeignKey("task_config.id"), nullable=True, index=True)
    execution_log_id: Mapped[str | None] = mapped_column(String(64), nullable=True, index=True)

    cpu_percent: Mapped[float | None] = mapped_column(Float, nullable=True)
    memory_rss_mb: Mapped[float | None] = mapped_column(Float, nullable=True)
    memory_vms_mb: Mapped[float | None] = mapped_column(Float, nullable=True)
    memory_percent: Mapped[float | None] = mapped_column(Float, nullable=True)
    num_threads: Mapped[int | None] = mapped_column(Integer, nullable=True)
    process_count: Mapped[int | None] = mapped_column(Integer, nullable=True)

    system_cpu_percent: Mapped[float | None] = mapped_column(Float, nullable=True)
    system_memory_percent: Mapped[float | None] = mapped_column(Float, nullable=True)
    system_memory_used_mb: Mapped[float | None] = mapped_column(Float, nullable=True)

    created_at: Mapped[datetime] = mapped_column(DateTime, default=datetime.utcnow, index=True)

    __table_args__ = (
        Index("idx_metric_task_time", "task_id", "created_at"),
        Index("idx_metric_log", "execution_log_id"),
    )


class TaskGroup(Base):
    __tablename__ = "task_group"

    id: Mapped[str] = mapped_column(String(64), primary_key=True, default=lambda: uuid.uuid4().hex[:16])
    name: Mapped[str] = mapped_column(String(128), nullable=False, unique=True)
    business_line: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    description: Mapped[str] = mapped_column(Text, default="")
    color: Mapped[str | None] = mapped_column(String(16), nullable=True)

    created_at: Mapped[datetime] = mapped_column(DateTime, default=datetime.utcnow)
    updated_at: Mapped[datetime] = mapped_column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)

    __table_args__ = (
        Index("idx_group_business", "business_line"),
    )


class SerialWorkflow(Base):
    __tablename__ = "serial_workflow"

    id: Mapped[str] = mapped_column(String(64), primary_key=True, default=lambda: uuid.uuid4().hex[:16])
    name: Mapped[str] = mapped_column(String(128), nullable=False)
    description: Mapped[str] = mapped_column(Text, default="")
    business_line: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    task_order: Mapped[dict] = mapped_column(JSON, nullable=False)

    enabled: Mapped[bool] = mapped_column(Boolean, default=True)
    created_at: Mapped[datetime] = mapped_column(DateTime, default=datetime.utcnow)
    updated_at: Mapped[datetime] = mapped_column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)

    __table_args__ = (
        Index("idx_workflow_business", "business_line"),
    )


class SerialWorkflowExecution(Base):
    __tablename__ = "serial_workflow_execution"

    id: Mapped[str] = mapped_column(String(64), primary_key=True, default=lambda: uuid.uuid4().hex[:16])
    workflow_id: Mapped[str] = mapped_column(String(64), ForeignKey("serial_workflow.id"), nullable=False, index=True)

    status: Mapped[str] = mapped_column(
        SAEnum("pending", "running", "success", "failed", "cancelled", name="workflow_status_enum"),
        default="pending",
    )
    current_task_index: Mapped[int] = mapped_column(Integer, default=0)
    total_tasks: Mapped[int] = mapped_column(Integer, default=0)

    started_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    finished_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    result_message: Mapped[str | None] = mapped_column(Text, nullable=True)

    created_at: Mapped[datetime] = mapped_column(DateTime, default=datetime.utcnow)


class ExecutionLog(Base):
    __tablename__ = "execution_log"

    id: Mapped[str] = mapped_column(String(64), primary_key=True, default=lambda: uuid.uuid4().hex[:16])
    task_id: Mapped[str] = mapped_column(String(64), ForeignKey("task_config.id"), nullable=False, index=True)
    task_name: Mapped[str] = mapped_column(String(128), nullable=False)
    business_line: Mapped[str] = mapped_column(String(64), nullable=False)

    workflow_execution_id: Mapped[str | None] = mapped_column(String(64), nullable=True, index=True)
    workflow_task_index: Mapped[int | None] = mapped_column(Integer, nullable=True)

    shard_index: Mapped[int] = mapped_column(Integer, default=0)
    shard_total: Mapped[int] = mapped_column(Integer, default=1)

    status: Mapped[str] = mapped_column(
        SAEnum("pending", "running", "success", "failed", "retrying", "circuit_open", name="exec_status_enum"),
        default="pending",
    )
    attempt: Mapped[int] = mapped_column(Integer, default=1)

    started_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    finished_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)

    result_code: Mapped[int | None] = mapped_column(Integer, nullable=True)
    result_message: Mapped[str | None] = mapped_column(Text, nullable=True)
    result_body: Mapped[str | None] = mapped_column(Text, nullable=True)

    created_at: Mapped[datetime] = mapped_column(DateTime, default=datetime.utcnow)

    task: Mapped["TaskConfig"] = relationship("TaskConfig", back_populates="execution_logs")

    __table_args__ = (
        Index("idx_exec_task_status", "task_id", "status"),
        Index("idx_exec_business_time", "business_line", "created_at"),
        Index("idx_exec_workflow", "workflow_execution_id"),
    )
