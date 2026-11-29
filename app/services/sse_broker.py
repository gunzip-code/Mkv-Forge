"""In-memory multi-lane SSE progress broadcaster and per-job rolling log ring buffers."""

from __future__ import annotations

import asyncio
from collections import deque
from typing import AsyncIterator

from app.config import AppConstants
from app.logging_config import format_cli_log_line
from app.models.schemas import ActiveJobSnapshot, JobProgressEvent
from app.utils.job_lanes import job_lane_sort_key, normalize_job_lane


class JobSSEBroker:
    """Pub/sub broker for real-time dual-lane job progress with reconnect catch-up."""

    def __init__(
        self,
        *,
        max_log_lines: int = AppConstants.JOB_LOG_BUFFER_MAX_LINES,
        subscriber_queue_size: int = AppConstants.JOB_SUBSCRIBER_QUEUE_MAXSIZE,
        max_retained_log_jobs: int = AppConstants.JOB_SSE_MAX_RETAINED_LOG_JOBS,
    ) -> None:
        self._max_log_lines = max_log_lines
        self._max_retained_log_jobs = max(1, int(max_retained_log_jobs))
        self._subscriber_queue_size = subscriber_queue_size
        self._subscribers: set[asyncio.Queue[JobProgressEvent | None]] = set()
        self._active_by_job: dict[str, JobProgressEvent] = {}
        self._logs_by_job: dict[str, deque[str]] = {}
        self._log_buffer: deque[str] = deque(maxlen=max_log_lines)
        self._latest: JobProgressEvent = JobProgressEvent(
            status=AppConstants.JOB_STATUS_IDLE
        )

    @property
    def recent_logs(self) -> list[str]:
        """Return a copy of the rolling log ring buffer for the primary/last job."""
        return list(self._log_buffer)

    def get_job_logs(self, job_id: str) -> list[str]:
        """Return a copy of the rolling log ring buffer for a specific job ID."""
        buf = self._logs_by_job.get(job_id)
        return list(buf) if buf is not None else []

    @property
    def subscriber_count(self) -> int:
        """Return number of currently connected SSE subscribers."""
        return len(self._subscribers)

    def _ordered_active_events(self) -> list[JobProgressEvent]:
        """Return active job progress events deterministically ordered (`media` before `io`)."""
        return sorted(
            self._active_by_job.values(),
            key=lambda ev: job_lane_sort_key(ev.lane),
        )

    def _prune_retained_logs(self) -> None:
        """Evict oldest inactive per-job log buffers beyond `_max_retained_log_jobs`."""
        while len(self._logs_by_job) > self._max_retained_log_jobs:
            evicted = False
            for candidate_id in list(self._logs_by_job.keys()):
                if candidate_id not in self._active_by_job:
                    self._logs_by_job.pop(candidate_id, None)
                    evicted = True
                    break
            if not evicted:
                break

    def _ensure_job_log_buffer(self, job_id: str) -> deque[str]:
        buf = self._logs_by_job.get(job_id)
        if buf is None:
            buf = deque(maxlen=self._max_log_lines)
            self._logs_by_job[job_id] = buf
            self._prune_retained_logs()
        return buf

    def get_snapshot(self) -> JobProgressEvent:
        """Return latest state snapshot with rolling logs and all active lane snapshots."""
        ordered_active = self._ordered_active_events()
        active_snapshots = [
            ActiveJobSnapshot(
                job_id=ev.job_id or "",
                filepath=ev.filepath or "",
                lane=normalize_job_lane(ev.lane),
                stage=ev.stage,
                stage_label=ev.stage_label,
                percent=ev.percent,
                speed=ev.speed,
                eta=ev.eta,
                status=ev.status,
                recent_logs=self.get_job_logs(ev.job_id or ""),
            )
            for ev in ordered_active
            if ev.job_id
        ]
        if ordered_active:
            primary = ordered_active[0]
            primary_logs = self.get_job_logs(primary.job_id or "")
            return primary.model_copy(
                update={
                    "recent_logs": primary_logs,
                    "active_jobs": active_snapshots,
                }
            )
        return self._latest.model_copy(
            update={
                "recent_logs": list(self._log_buffer),
                "active_jobs": [],
            }
        )

    @staticmethod
    def _push_to_queue(
        queue: asyncio.Queue[JobProgressEvent | None],
        item: JobProgressEvent | None,
    ) -> None:
        """Non-blocking bounded enqueue: drop oldest item when full, ignore race errors."""
        if queue.full():
            try:
                queue.get_nowait()
            except asyncio.QueueEmpty:
                pass
        try:
            queue.put_nowait(item)
        except asyncio.QueueFull:
            pass

    def _broadcast(self, event: JobProgressEvent) -> None:
        """Fan out an event to all connected SSE subscriber queues without blocking."""
        for queue in list(self._subscribers):
            self._push_to_queue(queue, event)

    def start_job(
        self,
        *,
        job_id: str,
        filepath: str,
        stage: str | None = None,
        stage_label: str | None = None,
        lane: str = AppConstants.JOB_LANE_MEDIA,
    ) -> None:
        """Initialize a fresh per-job log ring buffer for a started job and broadcast."""
        resolved_lane = normalize_job_lane(lane)
        fresh_buf: deque[str] = deque(maxlen=self._max_log_lines)
        self._logs_by_job[job_id] = fresh_buf
        self._log_buffer = fresh_buf
        event = JobProgressEvent(
            job_id=job_id,
            filepath=filepath,
            lane=resolved_lane,
            stage=stage,
            stage_label=stage_label,
            percent=0,
            status=AppConstants.JOB_STATUS_RUNNING,
        )
        self._active_by_job[job_id] = event
        self._prune_retained_logs()
        self._latest = event
        self._broadcast(event)

    def publish_progress(
        self,
        *,
        job_id: str,
        filepath: str,
        stage: str | None,
        stage_label: str | None,
        percent: int,
        speed: str | None = None,
        eta: str | None = None,
        status: str = AppConstants.JOB_STATUS_RUNNING,
        lane: str | None = None,
    ) -> None:
        """Update per-job progress snapshot and broadcast to subscribers."""
        existing = self._active_by_job.get(job_id)
        resolved_lane = normalize_job_lane(
            lane if lane is not None else (existing.lane if existing is not None else None)
        )
        bounded = max(0, min(100, int(percent)))
        event = JobProgressEvent(
            job_id=job_id,
            filepath=filepath,
            lane=resolved_lane,
            stage=stage,
            stage_label=stage_label,
            percent=bounded,
            speed=speed,
            eta=eta,
            status=status,
        )
        if status == AppConstants.JOB_STATUS_RUNNING:
            self._active_by_job[job_id] = event
        self._latest = event
        self._broadcast(event)

    def publish_log(
        self,
        *,
        job_id: str,
        filepath: str,
        log_line: str,
        lane: str | None = None,
    ) -> None:
        """Append a local-time prefixed CLI log line to the job's ring buffer and stream it."""
        formatted_line = format_cli_log_line(log_line)
        buf = self._ensure_job_log_buffer(job_id)
        buf.append(formatted_line)
        base = self._active_by_job.get(job_id) or self._latest
        resolved_lane = normalize_job_lane(
            lane if lane is not None else base.lane
        )
        event = base.model_copy(
            update={
                "job_id": job_id,
                "filepath": filepath,
                "lane": resolved_lane,
                "log_line": formatted_line,
                "recent_logs": None,
                "active_jobs": None,
            }
        )
        self._broadcast(event)

    def publish_terminal(
        self,
        *,
        job_id: str,
        filepath: str,
        status: str,
        stage: str | None = None,
        stage_label: str | None = None,
        percent: int = 0,
        warnings: list[str] | None = None,
        error_message: str | None = None,
        lane: str | None = None,
    ) -> None:
        """Publish a terminal job status (`completed`, `failed`, or `cancelled`)."""
        existing = self._active_by_job.pop(job_id, None)
        resolved_lane = normalize_job_lane(
            lane if lane is not None else (existing.lane if existing is not None else None)
        )
        event = JobProgressEvent(
            job_id=job_id,
            filepath=filepath,
            lane=resolved_lane,
            stage=stage,
            stage_label=stage_label,
            percent=max(0, min(100, int(percent))),
            status=status,
            warnings=list(warnings) if warnings else [],
            error_message=error_message,
        )
        remaining = self._ordered_active_events()
        if remaining:
            self._latest = remaining[0]
            self._log_buffer = self._ensure_job_log_buffer(remaining[0].job_id or "")
        else:
            self._latest = event
            if job_id in self._logs_by_job:
                self._log_buffer = self._logs_by_job[job_id]
        self._prune_retained_logs()
        self._broadcast(event)

    def close(self) -> None:
        """Signal all active SSE subscribers to terminate gracefully."""
        for queue in list(self._subscribers):
            self._push_to_queue(queue, None)

    def reset(self) -> None:
        """Clear in-memory snapshots and log buffers, disconnecting stale subscribers."""
        self._active_by_job.clear()
        self._logs_by_job.clear()
        self._log_buffer = deque(maxlen=self._max_log_lines)
        self._latest = JobProgressEvent(status=AppConstants.JOB_STATUS_IDLE)
        self.close()

    async def subscribe(self) -> AsyncIterator[JobProgressEvent]:
        """Yield current snapshot (with rolling logs and active lanes), then live events."""
        queue: asyncio.Queue[JobProgressEvent | None] = asyncio.Queue(
            maxsize=self._subscriber_queue_size
        )
        self._subscribers.add(queue)
        try:
            yield self.get_snapshot()
            while True:
                item = await queue.get()
                if item is None:
                    break
                yield item
        finally:
            self._subscribers.discard(queue)
