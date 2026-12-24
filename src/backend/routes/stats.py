from __future__ import annotations

import json
import os
from collections import Counter
from datetime import datetime

from fastapi import APIRouter, Depends
from pydantic import BaseModel

from lib.database import Database, Row, get_database
from routes.auth import get_current_user

router = APIRouter(prefix="/stats", tags=["stats"])


class ProcessStatusCount(BaseModel):
    queued: int
    processing: int
    completed: int
    failed: int


class FormatCount(BaseModel):
    format: str
    count: int


class FileActivity(BaseModel):
    """A file with the state of its latest process."""

    id: str
    name: str
    group_id: str
    group_name: str
    created_at: datetime
    status: str | None
    error: str | None
    row_count: int
    # Set when the file has one table, which the dashboard can open directly.
    table_id: str | None


class GroupActivity(BaseModel):
    id: str
    name: str
    file_count: int
    table_count: int
    active_at: datetime


class DashboardStatsResponse(BaseModel):
    log_group_count: int
    total_files: int
    total_rows: int
    processes: ProcessStatusCount
    avg_parser_confidence: float | None = None
    format_distribution: list[FormatCount]
    recent_files: list[FileActivity]
    failed_files: list[FileActivity]
    recent_groups: list[GroupActivity]


RECENT_FILES = 6
FAILED_FILES = 5
RECENT_GROUPS = 6


@router.get("", response_model=DashboardStatsResponse)
def get_dashboard_stats(
    current_user: Row = Depends(get_current_user),
    database: Database = Depends(get_database),
):
    log_group_count = (
        database.execute(
            "SELECT count(*) FROM log_groups WHERE user_id=?", (current_user.id,)
        ).scalar()
        or 0
    )
    # The stored result only samples the records, so its row counts come from the diagnostics.
    processes = database.execute(
        """SELECT log_processes.id, log_processes.file_id, log_processes.status, log_processes.error,
            json_extract(result, '$.table_definitions[0].table_name') AS table_id,
            json_array_length(result, '$.table_definitions') AS table_count,
            json_extract(result, '$.confidence') AS confidence,
            json_extract(result, '$.diagnostics.row_counts') AS row_counts
        FROM log_processes JOIN log_groups ON log_groups.id = log_processes.group_id
        WHERE log_groups.user_id=? ORDER BY log_processes.updated_at, log_processes.rowid""",
        (current_user.id,),
    ).all()
    statuses = Counter(process.status for process in processes)
    completed = [process for process in processes if process.status == "completed"]
    confidences = [
        max(0.0, min(float(process.confidence), 1.0))
        for process in completed
        if process.confidence is not None
    ]
    # Parsing a file again replaces its tables, so only its latest result counts.
    latest_results = {process.file_id or process.id: process for process in completed}
    row_counts = {
        key: sum(json.loads(process.row_counts).values()) if process.row_counts else 0
        for key, process in latest_results.items()
    }

    files = database.execute(
        """SELECT log_files.id, log_files.group_id, log_files.created_at, assets.name,
            log_groups.name AS group_name
        FROM log_files JOIN assets ON assets.id = log_files.asset_id
        JOIN log_groups ON log_groups.id = log_files.group_id
        WHERE log_groups.user_id=? ORDER BY log_files.created_at DESC, log_files.rowid DESC""",
        (current_user.id,),
    ).all()
    file_format_counts = Counter(
        os.path.splitext(file.name)[1].lower() or "unknown" for file in files
    )

    latest = {process.file_id: process for process in processes if process.file_id}

    def activity(file: Row) -> FileActivity:
        process = latest.get(file.id)
        result = latest_results.get(file.id)
        return FileActivity(
            **file,
            status=process.status if process else None,
            error=process.error if process else None,
            row_count=row_counts.get(file.id, 0),
            table_id=result.table_id if result and result.table_count == 1 else None,
        )

    failed = [
        file
        for file in files
        if file.id in latest and latest[file.id].status == "failed"
    ]

    groups = database.execute(
        """SELECT log_groups.id, log_groups.name,
            (SELECT count(*) FROM log_files WHERE group_id=log_groups.id) AS file_count,
            (SELECT count(*) FROM log_tables WHERE group_id=log_groups.id) AS table_count,
            coalesce((SELECT max(created_at) FROM log_files WHERE group_id=log_groups.id),
                log_groups.created_at) AS active_at
        FROM log_groups WHERE user_id=? ORDER BY active_at DESC, log_groups.rowid DESC LIMIT ?""",
        (current_user.id, RECENT_GROUPS),
    )

    format_distribution = [
        FormatCount(format=fmt, count=cnt)
        for fmt, cnt in file_format_counts.most_common()
    ]

    return DashboardStatsResponse(
        log_group_count=log_group_count,
        total_files=len(files),
        total_rows=sum(row_counts.values()),
        processes=ProcessStatusCount(
            queued=statuses["queued"],
            processing=statuses["processing"],
            completed=statuses["completed"],
            failed=statuses["failed"],
        ),
        avg_parser_confidence=round(sum(confidences) / len(confidences), 2)
        if confidences
        else None,
        format_distribution=format_distribution,
        recent_files=[activity(file) for file in files[:RECENT_FILES]],
        failed_files=[activity(file) for file in failed[:FAILED_FILES]],
        recent_groups=[GroupActivity(**group) for group in groups],
    )
