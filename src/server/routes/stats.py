from __future__ import annotations

import json
import os
from collections import Counter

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


class DashboardStatsResponse(BaseModel):
    log_group_count: int
    total_files: int
    total_rows: int
    processes: ProcessStatusCount
    avg_parser_confidence: float | None = None
    format_distribution: list[FormatCount]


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
    total_files = (
        database.execute(
            "SELECT count(*) FROM log_files WHERE user_id=?", (current_user.id,)
        ).scalar()
        or 0
    )

    # The stored result only samples the records, so its row counts come from the diagnostics.
    processes = database.execute(
        """SELECT log_processes.id, log_processes.file_id, log_processes.status,
            json_extract(result, '$.confidence') AS confidence,
            json_extract(result, '$.diagnostics.row_counts') AS row_counts
        FROM log_processes JOIN log_groups ON log_groups.id = log_processes.group_id
        WHERE log_groups.user_id=? ORDER BY log_processes.updated_at""",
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
    latest = {process.file_id or process.id: process for process in completed}
    total_rows = sum(
        sum(json.loads(process.row_counts).values())
        for process in latest.values()
        if process.row_counts
    )

    file_format_counts: Counter[str] = Counter()
    file_assets = database.execute(
        """SELECT assets.name FROM assets
        JOIN log_files ON log_files.asset_id = assets.id
        JOIN log_groups ON log_groups.id = log_files.group_id
        WHERE log_groups.user_id=?""",
        (current_user.id,),
    )
    for name in (row.name for row in file_assets):
        ext = os.path.splitext(name)[1].lower() or "unknown"
        file_format_counts[ext] += 1

    format_distribution = [
        FormatCount(format=fmt, count=cnt)
        for fmt, cnt in file_format_counts.most_common()
    ]

    return DashboardStatsResponse(
        log_group_count=log_group_count,
        total_files=total_files,
        total_rows=total_rows,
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
    )
