
from pydantic import BaseModel, Field
from datetime import datetime

class WaitTaskInput(BaseModel):
    seconds: float = Field(gt=0)


class ExitAtTaskInput(BaseModel):
    deadline_epoch: float = Field(gt=0)
    timeout_offset_ms: float = 0.0


class Job(BaseModel):
    id : int
    task_name : str
    status : str
    priority : int
    payload : str
    created_at : datetime