from sqlmodel import SQLModel, Field, select
from datetime import datetime
from typing import Optional

class Guest(SQLModel, table=True):
    id: Optional[int] = Field(default=None, primary_key=True)
    stay_id: str
    name: str = "Guest"
    language: str = "en"
    persona: str = "family"  # family | business | couple

class Request(SQLModel, table=True):
    id: Optional[int] = Field(default=None, primary_key=True)
    request_id: str
    stay_id: str
    channel: str = "web"
    text: str
    lang: str = "en"
    intent: Optional[str] = None
    entities_json: Optional[str] = None
    status: str = "new"  # new|assigned|accepted|completed|cancelled
    created_at: datetime = Field(default_factory=datetime.utcnow)
    updated_at: datetime = Field(default_factory=datetime.utcnow)
    eta_minutes: Optional[int] = None
    assignee: Optional[str] = None

class Feedback(SQLModel, table=True):
    id: Optional[int] = Field(default=None, primary_key=True)
    request_id: str
    rating: int  # 1-5
    comment: Optional[str] = None
    created_at: datetime = Field(default_factory=datetime.utcnow)

class Staff(SQLModel, table=True):
    id: Optional[int] = Field(default=None, primary_key=True)
    staff_id: str
    name: str
    dept: str = "housekeeping"  # housekeeping|ops|fnb
    available: bool = True
    active_tasks: int = 0

class Reminder(SQLModel, table=True):
    id: Optional[int] = Field(default=None, primary_key=True)
    stay_id: str
    message: str
    # Make due_at required so callers must set it (UTC)
    due_at: datetime
    status: str = "pending"  # pending|sent
    created_at: datetime = Field(default_factory=datetime.utcnow)

def now_iso() -> str:
    return datetime.utcnow().isoformat() + "Z"
