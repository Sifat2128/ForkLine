
from sqlalchemy import (
    Column,
    TIMESTAMP,
    Integer,
    String,
    Text,
    func,
)
from .database import Base


class Job(Base):
    __tablename__ = "jobs"

    id = Column(
        Integer,
        primary_key=True,
    )

    task_name = Column(
        String(100),
        nullable=False,
    )

    queue = Column(
        String(100),
        nullable=False,
        default="default",
        server_default="default",
    )

    status = Column(
        String(20),
        nullable=False,
        default="QUEUED",
    )

    priority = Column(
        Integer,
        nullable=False,
        default=0,
    )

    payload = Column(
        Text,
        nullable=True,
    )

    created_at = Column(
        TIMESTAMP(timezone=True),
        server_default=func.now(),
        nullable=False,
    )

    started_at = Column(
        TIMESTAMP(timezone=True),
        nullable=True,
    )

    worker_id = Column(
        String(100),
        nullable=True,
    )

    epoch = Column(
        Integer,
        nullable=False,
        default=0,
        server_default="0",
    )

    pgid = Column(
        Integer,
        nullable=True,
    )

    exit_code = Column(
        Integer,
        nullable=True,
    )

    exit_signal = Column(
        String(32),
        nullable=True,
    )

    context_switches = Column(
        Integer,
        nullable=False,
        default=0,
        server_default="0",
    )

    preemptions = Column(
        Integer,
        nullable=False,
        default=0,
        server_default="0",
    )

    finished_at = Column(
        TIMESTAMP(timezone=True),
        nullable=True,
    )

    suspended_at = Column(
        TIMESTAMP(timezone=True),
        nullable=True,
    )

    failure_reason = Column(
        Text,
        nullable=True,
    )


class Worker(Base):
    __tablename__ = "workers"

    id = Column(String(100),primary_key = True,)
    last_heartbeat = Column(TIMESTAMP(timezone = True) , nullable = False , server_default = func.now(),)
    status = Column(String(20) , nullable = False , default = "ACTIVE" , server_default = "ACTIVE",)


class JobEvent(Base):
    __tablename__ = "job_events"

    id = Column(Integer, primary_key=True)
    run_id = Column(String(64), nullable=True, index=True)
    job_id = Column(Integer, nullable=True, index=True)
    worker_id = Column(String(100), nullable=True, index=True)
    ts = Column(TIMESTAMP(timezone=True), nullable=False, server_default=func.now())
    kind = Column(String(48), nullable=False)
    epoch = Column(Integer, nullable=True)
    detail = Column(Text, nullable=True)
