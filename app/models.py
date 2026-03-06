from __future__ import annotations

from enum import Enum
from typing import Any, Dict, List, Optional

from pydantic import BaseModel, Field


class SessionStatus(str, Enum):
    PLANNING = "PLANNING"
    EXECUTING = "EXECUTING"
    RECOVERING = "RECOVERING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"


class StepType(str, Enum):
    FETCH_DATA = "FetchData"
    CALCULATE_RISK = "CalculateRisk"
    FORMAT_RESPONSE = "FormatResponse"
    FETCH_BACKUP_DATA = "FetchBackupData"


class StepOutcome(str, Enum):
    PENDING = "PENDING"
    RUNNING = "RUNNING"
    SUCCESS = "SUCCESS"
    FAILED = "FAILED"
    SKIPPED = "SKIPPED"


class Step(BaseModel):
    id: str
    type: StepType
    description: str
    params: Dict[str, Any] = Field(default_factory=dict)
    outcome: StepOutcome = StepOutcome.PENDING
    error: Optional[str] = None
    result: Optional[Dict[str, Any]] = None


class SessionState(BaseModel):
    session_id: str
    query: str
    status: SessionStatus
    steps: List[Step] = Field(default_factory=list)
    current_step_index: int = 0
    created_at: float
    updated_at: float
    final_answer: Optional[str] = None
    error: Optional[str] = None


class StartSessionRequest(BaseModel):
    query: str


class StartSessionResponse(BaseModel):
    session_id: str
    status: SessionStatus


class SessionView(BaseModel):
    state: SessionState
    thinking_history: List[str]
