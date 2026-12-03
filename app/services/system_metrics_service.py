"""Zero-dependency Host Total vs. MKV Forge (app + spawned children) telemetry service.

Design & Guardrails:
1. Non-blocking: All `/proc`, `ps`/`vm_stat`, and `shutil.disk_usage` sampling runs inside
   `asyncio.to_thread()` behind a 1.0s snapshot cache lock so slow NAS mounts or macOS
   subprocesses never stall FastAPI's event loop or SSE streams.
2. Safe PID delta tracking & comm normalization: Linux per-PID CPU deltas are keyed by
   `(pid, starttime)` to prevent PID-reuse spikes, and exited PIDs are pruned on every
   sample. Process names are normalized with `os.path.basename(comm).lower()` so full
   paths (e.g. macOS `/opt/homebrew/bin/ffmpeg`) match known engines reliably.
3. Missing scratch dir safety: Walks up to the nearest existing ancestor directory for
   `st_dev` / `shutil.disk_usage`, returning `scratch=None` gracefully on `OSError`.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
import logging
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from typing import Any

from app.config import AppConstants, Settings
from app.db.repositories import JobRepository, utc_now_iso
from app.models.schemas import (
    EngineProcessMetric,
    ScratchDiskMetric,
    SystemMetricsResponse,
)
from app.services.processing_policy import resolve_processing_policy
from app.services.user_settings import UserSettingsService

logger = logging.getLogger(__name__)

_KB_BYTES: int = 1024
_PERCENT_SCALE: float = 100.0
_PERCENT_PRECISION: int = 1
_MIN_CPU_CORES: float = 1.0
_MIN_LINUX_STAT_FIELDS_AFTER_COMM: int = 20
_STAT_IDX_PPID: int = 1
_STAT_IDX_UTIME: int = 11
_STAT_IDX_STIME: int = 12
_STAT_IDX_STARTTIME: int = 19
_PS_SPLIT_MAX: int = 4
_VM_STAT_PAGE_SIZE_DEFAULT: int = 4096
_VM_STAT_PAGE_SIZE_RE = re.compile(r"page size of (\d+) bytes", re.IGNORECASE)
_LINUX_PROC_ROOT = Path("/proc")
_CGROUP_V2_CPU_MAX = Path("/sys/fs/cgroup/cpu.max")
_CGROUP_V1_CPU_QUOTA = Path("/sys/fs/cgroup/cpu/cpu.cfs_quota_us")
_CGROUP_V1_CPU_PERIOD = Path("/sys/fs/cgroup/cpu/cpu.cfs_period_us")


@dataclass(frozen=True, slots=True)
class LinuxProcEntry:
    """Parsed `/proc/<pid>/stat` + optional `/proc/<pid>/status` fields for one PID."""

    pid: int
    comm: str
    ppid: int
    cpu_ticks: int
    starttime: int
    rss_bytes: int = 0


@dataclass(frozen=True, slots=True)
class MacOsPsEntry:
    """Parsed single row from `ps -axo pid=,ppid=,pcpu=,rss=,comm=`."""

    pid: int
    ppid: int
    cpu_percent: float
    rss_bytes: int
    comm: str


def clamp_percent(value: float, *, upper: float = _PERCENT_SCALE) -> float:
    """Clamp a percentage value into `[0.0, upper]` rounded to 1 decimal place."""
    bounded_upper = max(0.0, min(_PERCENT_SCALE, float(upper)))
    if value <= 0.0:
        return 0.0
    if value >= bounded_upper:
        return round(bounded_upper, _PERCENT_PRECISION)
    return round(float(value), _PERCENT_PRECISION)


def normalize_engine_name(raw_comm: str | None) -> str | None:
    """Normalize a raw process name/path and return the canonical engine key if recognized."""
    if not raw_comm:
        return None
    cleaned = str(raw_comm).strip().strip("()")
    if not cleaned:
        return None
    base = os.path.basename(cleaned).lower()
    if base.endswith(".exe"):
        base = base[:-4]
    if base in AppConstants.SYSTEM_METRICS_KNOWN_ENGINES:
        return base
    return None


def collect_descendant_pids(
    root_pid: int,
    ppid_map: dict[int, list[int]],
) -> set[int]:
    """Return `{root_pid}` union all reachable child PIDs (cycle-safe BFS)."""
    visited: set[int] = {int(root_pid)}
    queue: list[int] = [int(root_pid)]
    while queue:
        current = queue.pop()
        for child in ppid_map.get(current, ()):
            child_int = int(child)
            if child_int not in visited:
                visited.add(child_int)
                queue.append(child_int)
    return visited


def parse_linux_host_cpu_jiffies(proc_stat_text: str) -> tuple[int, int] | None:
    """Parse `/proc/stat` aggregate `cpu` line into `(active_jiffies, total_jiffies)`."""
    for line in proc_stat_text.splitlines():
        if not line.startswith("cpu "):
            continue
        parts = line.split()[1:]
        if len(parts) < 4:
            return None
        try:
            values = [int(tok) for tok in parts]
        except ValueError:
            return None
        user = values[0]
        nice = values[1]
        system = values[2]
        idle = values[3]
        iowait = values[4] if len(values) > 4 else 0
        irq = values[5] if len(values) > 5 else 0
        softirq = values[6] if len(values) > 6 else 0
        steal = values[7] if len(values) > 7 else 0
        active = user + nice + system + irq + softirq + steal
        total = active + idle + iowait
        if total <= 0:
            return None
        return active, total
    return None


def parse_linux_meminfo(meminfo_text: str) -> tuple[int, int]:
    """Parse `/proc/meminfo` into `(used_bytes, total_bytes)`."""
    values_kb: dict[str, int] = {}
    for line in meminfo_text.splitlines():
        if ":" not in line:
            continue
        key, raw_val = line.split(":", 1)
        tokens = raw_val.strip().split()
        if not tokens:
            continue
        try:
            values_kb[key.strip()] = int(tokens[0])
        except ValueError:
            continue
    total_kb = max(0, values_kb.get("MemTotal", 0))
    if total_kb <= 0:
        return 0, 0
    if "MemAvailable" in values_kb:
        avail_kb = max(0, min(total_kb, values_kb["MemAvailable"]))
    else:
        avail_kb = max(
            0,
            min(
                total_kb,
                values_kb.get("MemFree", 0)
                + values_kb.get("Buffers", 0)
                + values_kb.get("Cached", 0),
            ),
        )
    used_kb = max(0, total_kb - avail_kb)
    return used_kb * _KB_BYTES, total_kb * _KB_BYTES


def parse_linux_proc_stat_line(content: str) -> LinuxProcEntry | None:
    """Parse `/proc/<pid>/stat` safely even when `comm` contains spaces or parentheses."""
    text = content.strip()
    open_idx = text.find("(")
    close_idx = text.rfind(")")
    if open_idx <= 0 or close_idx <= open_idx:
        return None
    try:
        pid = int(text[:open_idx].strip())
    except ValueError:
        return None
    comm = text[open_idx + 1 : close_idx]
    rest = text[close_idx + 1 :].strip().split()
    if len(rest) < _MIN_LINUX_STAT_FIELDS_AFTER_COMM:
        return None
    try:
        ppid = int(rest[_STAT_IDX_PPID])
        utime = int(rest[_STAT_IDX_UTIME])
        stime = int(rest[_STAT_IDX_STIME])
        starttime = int(rest[_STAT_IDX_STARTTIME])
    except ValueError:
        return None
    return LinuxProcEntry(
        pid=pid,
        comm=comm,
        ppid=ppid,
        cpu_ticks=max(0, utime + stime),
        starttime=starttime,
    )


def parse_linux_status_rss_bytes(status_text: str) -> int:
    """Parse `VmRSS` from `/proc/<pid>/status` into bytes."""
    for line in status_text.splitlines():
        if not line.startswith("VmRSS:"):
            continue
        tokens = line.split(":", 1)[1].strip().split()
        if not tokens:
            return 0
        try:
            return max(0, int(tokens[0])) * _KB_BYTES
        except ValueError:
            return 0
    return 0


def parse_linux_cgroup_cpu_cores(
    *,
    host_cores: float,
    v2_cpu_max_text: str | None = None,
    v1_quota_text: str | None = None,
    v1_period_text: str | None = None,
) -> float:
    """Return effective CPU cores respecting Linux cgroup v2/v1 quotas when configured."""
    safe_host = max(_MIN_CPU_CORES, float(host_cores))
    if v2_cpu_max_text:
        parts = v2_cpu_max_text.strip().split()
        if len(parts) >= 2 and parts[0] != "max":
            try:
                quota = float(parts[0])
                period = float(parts[1])
                if quota > 0 and period > 0:
                    return round(min(safe_host, max(0.1, quota / period)), 2)
            except ValueError:
                pass
    if v1_quota_text and v1_period_text:
        try:
            quota = float(v1_quota_text.strip())
            period = float(v1_period_text.strip())
            if quota > 0 and period > 0:
                return round(min(safe_host, max(0.1, quota / period)), 2)
        except ValueError:
            pass
    return safe_host


def parse_macos_ps_output(ps_text: str) -> list[MacOsPsEntry]:
    """Parse `ps -axo pid=,ppid=,pcpu=,rss=,comm=` output cleanly (handles spaces in paths)."""
    entries: list[MacOsPsEntry] = []
    for raw_line in ps_text.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        parts = line.split(None, _PS_SPLIT_MAX)
        if len(parts) < 5:
            continue
        try:
            pid = int(parts[0])
            ppid = int(parts[1])
            pcpu = max(0.0, float(parts[2]))
            rss_kb = max(0, int(parts[3]))
        except ValueError:
            continue
        entries.append(
            MacOsPsEntry(
                pid=pid,
                ppid=ppid,
                cpu_percent=pcpu,
                rss_bytes=rss_kb * _KB_BYTES,
                comm=parts[4].strip(),
            )
        )
    return entries


def parse_macos_vm_stat(vm_stat_text: str, total_ram_bytes: int) -> tuple[int, int]:
    """Parse macOS `vm_stat` output into `(used_bytes, total_bytes)`."""
    safe_total = max(0, int(total_ram_bytes))
    if safe_total <= 0:
        return 0, 0
    page_size = _VM_STAT_PAGE_SIZE_DEFAULT
    counts: dict[str, int] = {}
    for line in vm_stat_text.splitlines():
        m = _VM_STAT_PAGE_SIZE_RE.search(line)
        if m:
            try:
                page_size = max(1, int(m.group(1)))
            except ValueError:
                pass
            continue
        if ":" not in line:
            continue
        key, raw_val = line.split(":", 1)
        cleaned_val = raw_val.strip().rstrip(".")
        try:
            counts[key.strip().lower()] = max(0, int(cleaned_val))
        except ValueError:
            continue
    used_pages = (
        counts.get("pages active", 0)
        + counts.get("pages wired down", 0)
        + counts.get("pages occupied by compressor", 0)
    )
    used_bytes = min(safe_total, max(0, used_pages * page_size))
    return used_bytes, safe_total


def resolve_existing_stat_path(target: Path) -> Path | None:
    """Return `target` or its nearest existing ancestor directory (Guardrail #3)."""
    current = target
    while True:
        try:
            if current.exists():
                return current
        except OSError:
            return None
        parent = current.parent
        if parent == current:
            return None
        current = parent


def _read_text_quiet(path: Path) -> str | None:
    try:
        return path.read_text(encoding="utf-8", errors="replace")
    except OSError:
        return None


class SystemMetricsService:
    """Thread-safe, non-blocking Host Total vs. MKV Forge runtime telemetry collector."""

    def __init__(
        self,
        *,
        settings: Settings,
        job_repo: JobRepository,
        scanner: Any | None = None,
        user_settings_service: UserSettingsService | None = None,
        proc_root: Path = _LINUX_PROC_ROOT,
        platform_name: str | None = None,
        root_pid: int | None = None,
    ) -> None:
        self._settings = settings
        self._job_repo = job_repo
        self._scanner = scanner
        self._user_settings_service = user_settings_service
        self._proc_root = proc_root
        self._platform = platform_name or sys.platform
        self._root_pid = int(root_pid) if root_pid is not None else os.getpid()

        self._lock = threading.Lock()
        self._prev_host_jiffies: tuple[int, int] | None = None
        # Guardrail #2: key Linux per-PID CPU deltas by `(pid, starttime)` and prune exited PIDs
        self._prev_proc_ticks: dict[tuple[int, int], int] = {}
        self._cached_snapshot: SystemMetricsResponse | None = None
        self._cached_at_monotonic: float = 0.0

    async def warmup(self) -> None:
        """Seed initial CPU tick baselines at app startup so the first UI load has valid deltas."""
        try:
            await asyncio.to_thread(self._collect_snapshot_sync, True)
        except Exception as exc:
            logger.debug("System metrics warmup skipped: %s", exc)

    async def get_snapshot(self, *, force: bool = False) -> SystemMetricsResponse:
        """Return a fresh or 1.0s-cached telemetry snapshot without blocking the event loop."""
        # Guardrail #1: execute all /proc, ps/vm_stat, and disk_usage I/O off the event loop
        return await asyncio.to_thread(self._collect_snapshot_sync, force)

    def _collect_snapshot_sync(self, force: bool = False) -> SystemMetricsResponse:
        with self._lock:
            now_mono = time.monotonic()
            if (
                not force
                and self._cached_snapshot is not None
                and (now_mono - self._cached_at_monotonic)
                < AppConstants.SYSTEM_METRICS_CACHE_TTL_SEC
            ):
                return self._cached_snapshot

            snapshot = self._sample_uncached_sync()
            self._cached_snapshot = snapshot
            self._cached_at_monotonic = time.monotonic()
            return snapshot

    def _sample_uncached_sync(self) -> SystemMetricsResponse:
        host_cores = float(max(1, os.cpu_count() or 1))
        platform_label = (
            "linux"
            if self._platform.startswith("linux")
            else ("darwin" if self._platform == "darwin" else "other")
        )

        if platform_label == "linux":
            (
                cpu_cores,
                app_cpu_pct,
                host_cpu_pct,
                app_ram_bytes,
                host_ram_used,
                host_ram_total,
                engines,
            ) = self._sample_linux_sync(host_cores)
        elif platform_label == "darwin":
            (
                cpu_cores,
                app_cpu_pct,
                host_cpu_pct,
                app_ram_bytes,
                host_ram_used,
                host_ram_total,
                engines,
            ) = self._sample_macos_sync(host_cores)
        else:
            cpu_cores = host_cores
            app_cpu_pct = 0.0
            host_cpu_pct = 0.0
            app_ram_bytes = 0
            host_ram_used = 0
            host_ram_total = 0
            engines = []

        # Mathematical invariants for stacked dual-tone bars: 0 <= app <= host <= 100
        host_cpu_pct = clamp_percent(host_cpu_pct)
        app_cpu_pct = clamp_percent(app_cpu_pct, upper=host_cpu_pct)

        host_ram_total = max(0, int(host_ram_total))
        host_ram_used = min(host_ram_total, max(0, int(host_ram_used)))
        app_ram_bytes = min(host_ram_used if host_ram_used > 0 else host_ram_total, max(0, int(app_ram_bytes))) if host_ram_total > 0 else max(0, int(app_ram_bytes))
        host_ram_pct = (
            clamp_percent((host_ram_used / host_ram_total) * _PERCENT_SCALE)
            if host_ram_total > 0
            else 0.0
        )
        app_ram_pct = (
            clamp_percent(
                (app_ram_bytes / host_ram_total) * _PERCENT_SCALE,
                upper=host_ram_pct,
            )
            if host_ram_total > 0
            else 0.0
        )

        active_jobs_count = 0
        queued_jobs_count = 0
        try:
            active_jobs_count = len(self._job_repo.list_active())
            queued_jobs_count = len(self._job_repo.list_queued())
        except Exception:
            pass

        scan_running = bool(
            self._scanner is not None and getattr(self._scanner, "is_running", False)
        )
        is_busy = active_jobs_count > 0 or bool(engines) or scan_running
        status = (
            AppConstants.SYSTEM_METRICS_STATUS_BUSY
            if is_busy
            else AppConstants.SYSTEM_METRICS_STATUS_IDLE
        )
        scratch = self._collect_scratch_metric_sync()

        return SystemMetricsResponse(
            status=status,  # type: ignore[arg-type]
            platform=platform_label,
            cpu_cores=cpu_cores,
            app_cpu_percent=app_cpu_pct,
            host_cpu_percent=host_cpu_pct,
            app_ram_bytes=app_ram_bytes,
            app_ram_percent=app_ram_pct,
            host_ram_used_bytes=host_ram_used,
            host_ram_total_bytes=host_ram_total,
            host_ram_percent=host_ram_pct,
            engines=engines,
            active_jobs_count=active_jobs_count,
            queued_jobs_count=queued_jobs_count,
            scan_running=scan_running,
            scratch=scratch,
            sampled_at=utc_now_iso(),
        )

    def _sample_linux_sync(
        self, host_cores: float
    ) -> tuple[float, float, float, int, int, int, list[EngineProcessMetric]]:
        proc_stat_text = _read_text_quiet(self._proc_root / "stat") or ""
        meminfo_text = _read_text_quiet(self._proc_root / "meminfo") or ""
        host_jiffies = parse_linux_host_cpu_jiffies(proc_stat_text)
        host_ram_used, host_ram_total = parse_linux_meminfo(meminfo_text)

        effective_cores = parse_linux_cgroup_cpu_cores(
            host_cores=host_cores,
            v2_cpu_max_text=_read_text_quiet(_CGROUP_V2_CPU_MAX),
            v1_quota_text=_read_text_quiet(_CGROUP_V1_CPU_QUOTA),
            v1_period_text=_read_text_quiet(_CGROUP_V1_CPU_PERIOD),
        )

        # Scan numeric PID directories under /proc
        entries_by_pid: dict[int, LinuxProcEntry] = {}
        ppid_map: dict[int, list[int]] = {}
        try:
            with os.scandir(self._proc_root) as it:
                for dirent in it:
                    if not dirent.name.isdigit():
                        continue
                    stat_text = _read_text_quiet(Path(dirent.path) / "stat")
                    if not stat_text:
                        continue
                    parsed = parse_linux_proc_stat_line(stat_text)
                    if parsed is None:
                        continue
                    entries_by_pid[parsed.pid] = parsed
                    ppid_map.setdefault(parsed.ppid, []).append(parsed.pid)
        except OSError:
            pass

        tree_pids = collect_descendant_pids(self._root_pid, ppid_map)

        # Host CPU delta
        host_cpu_pct = 0.0
        delta_host_total = 0
        if host_jiffies is not None and self._prev_host_jiffies is not None:
            delta_active = max(0, host_jiffies[0] - self._prev_host_jiffies[0])
            delta_host_total = max(0, host_jiffies[1] - self._prev_host_jiffies[1])
            if delta_host_total > 0:
                host_cpu_pct = (delta_active / delta_host_total) * _PERCENT_SCALE
        self._prev_host_jiffies = host_jiffies

        # Guardrail #2: Key per-PID deltas by `(pid, starttime)` and rebuild dict to prune exited PIDs
        next_proc_ticks: dict[tuple[int, int], int] = {}
        app_delta_ticks = 0
        app_ram_bytes = 0
        engine_agg: dict[str, dict[str, Any]] = {}

        for pid in tree_pids:
            entry = entries_by_pid.get(pid)
            if entry is None:
                continue
            key = (entry.pid, entry.starttime)
            next_proc_ticks[key] = entry.cpu_ticks
            prev_ticks = self._prev_proc_ticks.get(key)
            pid_delta = max(0, entry.cpu_ticks - prev_ticks) if prev_ticks is not None else 0
            app_delta_ticks += pid_delta

            status_text = _read_text_quiet(self._proc_root / str(pid) / "status") or ""
            rss = parse_linux_status_rss_bytes(status_text)
            app_ram_bytes += rss

            engine_name = normalize_engine_name(entry.comm)
            if engine_name is not None:
                bucket = engine_agg.setdefault(
                    engine_name, {"count": 0, "delta_ticks": 0, "ram_bytes": 0}
                )
                bucket["count"] += 1
                bucket["delta_ticks"] += pid_delta
                bucket["ram_bytes"] += rss

        self._prev_proc_ticks = next_proc_ticks

        app_cpu_pct = (
            (app_delta_ticks / delta_host_total) * _PERCENT_SCALE
            if delta_host_total > 0
            else 0.0
        )

        engines: list[EngineProcessMetric] = []
        for eng_name in AppConstants.SYSTEM_METRICS_KNOWN_ENGINES:
            bucket = engine_agg.get(eng_name)
            if not bucket:
                continue
            eng_cpu = (
                (bucket["delta_ticks"] / delta_host_total) * _PERCENT_SCALE
                if delta_host_total > 0
                else 0.0
            )
            engines.append(
                EngineProcessMetric(
                    name=eng_name,
                    count=int(bucket["count"]),
                    cpu_percent=clamp_percent(eng_cpu),
                    ram_bytes=int(bucket["ram_bytes"]),
                )
            )

        return (
            effective_cores,
            app_cpu_pct,
            host_cpu_pct,
            app_ram_bytes,
            host_ram_used,
            host_ram_total,
            engines,
        )

    def _run_cmd_quiet(self, cmd: list[str]) -> str:
        try:
            proc = subprocess.run(
                cmd,
                capture_output=True,
                text=True,
                timeout=AppConstants.SYSTEM_METRICS_SUBPROCESS_TIMEOUT_SEC,
                check=False,
            )
            return proc.stdout if proc.returncode == 0 else ""
        except (OSError, subprocess.SubprocessError):
            return ""

    def _sample_macos_sync(
        self, host_cores: float
    ) -> tuple[float, float, float, int, int, int, list[EngineProcessMetric]]:
        ps_out = self._run_cmd_quiet(
            ["ps", "-axo", "pid=,ppid=,pcpu=,rss=,comm="]
        )
        entries = parse_macos_ps_output(ps_out)
        entries_by_pid = {e.pid: e for e in entries}
        ppid_map: dict[int, list[int]] = {}
        for e in entries:
            ppid_map.setdefault(e.ppid, []).append(e.pid)

        tree_pids = collect_descendant_pids(self._root_pid, ppid_map)
        safe_cores = max(_MIN_CPU_CORES, float(host_cores))

        host_pcpu_sum = sum(e.cpu_percent for e in entries)
        host_cpu_pct = host_pcpu_sum / safe_cores

        app_pcpu_sum = 0.0
        app_ram_bytes = 0
        engine_agg: dict[str, dict[str, Any]] = {}
        for pid in tree_pids:
            entry = entries_by_pid.get(pid)
            if entry is None:
                continue
            app_pcpu_sum += entry.cpu_percent
            app_ram_bytes += entry.rss_bytes
            engine_name = normalize_engine_name(entry.comm)
            if engine_name is not None:
                bucket = engine_agg.setdefault(
                    engine_name, {"count": 0, "pcpu": 0.0, "ram_bytes": 0}
                )
                bucket["count"] += 1
                bucket["pcpu"] += entry.cpu_percent
                bucket["ram_bytes"] += entry.rss_bytes

        app_cpu_pct = app_pcpu_sum / safe_cores
        engines = [
            EngineProcessMetric(
                name=eng_name,
                count=int(engine_agg[eng_name]["count"]),
                cpu_percent=clamp_percent(engine_agg[eng_name]["pcpu"] / safe_cores),
                ram_bytes=int(engine_agg[eng_name]["ram_bytes"]),
            )
            for eng_name in AppConstants.SYSTEM_METRICS_KNOWN_ENGINES
            if eng_name in engine_agg
        ]

        memsize_raw = self._run_cmd_quiet(["sysctl", "-n", "hw.memsize"]).strip()
        try:
            host_ram_total = max(0, int(memsize_raw))
        except ValueError:
            host_ram_total = 0
        vm_stat_out = self._run_cmd_quiet(["vm_stat"])
        host_ram_used, host_ram_total = parse_macos_vm_stat(vm_stat_out, host_ram_total)

        return (
            safe_cores,
            app_cpu_pct,
            host_cpu_pct,
            app_ram_bytes,
            host_ram_used,
            host_ram_total,
            engines,
        )

    def _collect_scratch_metric_sync(self) -> ScratchDiskMetric | None:
        """Resolve effective scratch/temp mount headroom safely (Guardrail #3)."""
        scratch_target: Path | None = None
        path_label = "Temp"

        if self._user_settings_service is not None:
            try:
                user_settings = self._user_settings_service.get(user_id=None)
                policy = resolve_processing_policy(
                    user_settings, settings=self._settings
                )
                if policy.scratch_dir is not None:
                    scratch_target = policy.scratch_dir
                    path_label = "Scratch"
            except Exception:
                scratch_target = None

        if scratch_target is None:
            if self._settings.scratch_dir is not None:
                scratch_target = self._settings.scratch_dir
                path_label = "Scratch"
            else:
                scratch_target = Path(tempfile.gettempdir())
                path_label = "Temp"

        # Guardrail #3: fall back to nearest existing parent if scratch_dir isn't created yet
        stat_target = resolve_existing_stat_path(scratch_target)
        if stat_target is None:
            return None

        try:
            scratch_stat = os.stat(stat_target)
            usage = shutil.disk_usage(stat_target)
        except OSError:
            return None

        total_bytes = max(0, int(usage.total))
        free_bytes = max(0, int(usage.free))
        used_bytes = max(0, int(usage.used))
        used_percent = (
            clamp_percent((used_bytes / total_bytes) * _PERCENT_SCALE)
            if total_bytes > 0
            else 0.0
        )

        is_separate_mount = False
        storage_existing = resolve_existing_stat_path(self._settings.storage_dir)
        if storage_existing is not None:
            try:
                storage_stat = os.stat(storage_existing)
                is_separate_mount = scratch_stat.st_dev != storage_stat.st_dev
            except OSError:
                is_separate_mount = False

        is_low = (
            (total_bytes > 0 and free_bytes < AppConstants.SYSTEM_METRICS_SCRATCH_LOW_FREE_BYTES)
            or used_percent >= AppConstants.SYSTEM_METRICS_SCRATCH_LOW_USED_PERCENT
        )
        should_display = is_separate_mount or is_low

        return ScratchDiskMetric(
            path_label=path_label,
            free_bytes=free_bytes,
            total_bytes=total_bytes,
            used_percent=used_percent,
            is_separate_mount=is_separate_mount,
            is_low=is_low,
            should_display=should_display,
        )
