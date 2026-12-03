"""Exhaustive unit & Node VM tests for Host Total vs. MKV Forge telemetry."""

from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path
import shutil
import subprocess
from types import SimpleNamespace
from typing import Any

import pytest

from app.config import AppConstants, Settings
from app.db.connection import DatabaseManager
from app.db.repositories import AppStateRepository, JobRepository
from app.services.system_metrics_service import (
    SystemMetricsService,
    clamp_percent,
    collect_descendant_pids,
    normalize_engine_name,
    parse_linux_cgroup_cpu_cores,
    parse_linux_host_cpu_jiffies,
    parse_linux_meminfo,
    parse_linux_proc_stat_line,
    parse_linux_status_rss_bytes,
    parse_macos_ps_output,
    parse_macos_vm_stat,
    resolve_existing_stat_path,
)
from app.services.user_settings import UserSettingsService

REPO_ROOT = Path(__file__).resolve().parents[2]
CONSTANTS_JS = REPO_ROOT / "app" / "static" / "js" / "constants.js"
FORMATTERS_JS = REPO_ROOT / "app" / "static" / "js" / "formatters.js"
METRICS_CTRL_JS = REPO_ROOT / "app" / "static" / "js" / "system_metrics_controller.js"


def _make_settings(tmp_path: Path, *, scratch_dir: Path | None = None) -> Settings:
    storage_dir = tmp_path / "storage"
    data_dir = tmp_path / "data"
    storage_dir.mkdir(parents=True, exist_ok=True)
    data_dir.mkdir(parents=True, exist_ok=True)
    return Settings(
        storage_dir=storage_dir,
        data_dir=data_dir,
        static_dir=REPO_ROOT / "app" / "static",
        health_timeout_sec=5.0,
        scan_timeout_sec=30.0,
        log_level="INFO",
        watch_mode="off",
        scratch_dir=scratch_dir,
    )


def _write_fake_proc_pid(
    proc_root: Path,
    *,
    pid: int,
    comm: str,
    ppid: int,
    utime: int,
    stime: int,
    starttime: int,
    rss_kb: int,
) -> None:
    """Create a realistic `/proc/<pid>/stat` and `/proc/<pid>/status` pair."""
    pid_dir = proc_root / str(pid)
    pid_dir.mkdir(parents=True, exist_ok=True)
    # Fields after `(comm)`: 3:state, 4:ppid, 5..13:zeros(9), 14:utime, 15:stime,
    # 16..21:zeros(6), 22:starttime
    fields_after = ["S", str(ppid)] + ["0"] * 9 + [str(utime), str(stime)] + ["0"] * 6 + [str(starttime)]
    (pid_dir / "stat").write_text(f"{pid} ({comm}) {' '.join(fields_after)}\n", encoding="utf-8")
    (pid_dir / "status").write_text(
        f"Name:\t{comm}\nState:\tS (sleeping)\nVmRSS:\t{rss_kb} kB\n",
        encoding="utf-8",
    )


class TestPureParsersAndHelpers:
    """Positive, negative, and edge-case tests for pure Linux/macOS telemetry parsers."""

    def test_normalize_engine_name_handles_paths_casing_and_non_engines(self) -> None:
        assert normalize_engine_name("ffmpeg") == "ffmpeg"
        assert normalize_engine_name("/opt/homebrew/bin/ffmpeg") == "ffmpeg"
        assert normalize_engine_name("/Applications/MKVToolNix.app/Contents/MacOS/MKVMERGE") == "mkvmerge"
        assert normalize_engine_name("(ffprobe)") == "ffprobe"
        assert normalize_engine_name("mkvpropedit.exe") == "mkvpropedit"
        assert normalize_engine_name("python3") is None
        assert normalize_engine_name("/usr/bin/nice") is None
        assert normalize_engine_name("") is None
        assert normalize_engine_name(None) is None

    def test_clamp_percent_and_cycle_safe_descendant_walk(self) -> None:
        assert clamp_percent(-5.0) == 0.0
        assert clamp_percent(150.0) == 100.0
        assert clamp_percent(60.0, upper=42.5) == 42.5
        assert clamp_percent(12.345) == 12.3

        # Cycle in ppid map cannot infinite-loop
        ppid_map = {10: [20, 30], 20: [40], 40: [10], 99: [100]}
        assert collect_descendant_pids(10, ppid_map) == {10, 20, 30, 40}

    def test_parse_linux_host_cpu_jiffies_valid_and_malformed(self) -> None:
        sample = (
            "cpu  1000 50 500 8000 200 10 20 30 0 0\n"
            "cpu0 500 25 250 4000 100 5 10 15 0 0\n"
        )
        # active = 1000+50+500+10+20+30 = 1610; idle_all = 8000+200 = 8200; total = 9810
        assert parse_linux_host_cpu_jiffies(sample) == (1610, 9810)
        assert parse_linux_host_cpu_jiffies("cpu0 1 2 3 4\n") is None
        assert parse_linux_host_cpu_jiffies("cpu  1 2\n") is None
        assert parse_linux_host_cpu_jiffies("cpu  bad data here now\n") is None
        assert parse_linux_host_cpu_jiffies("") is None

    def test_parse_linux_meminfo_available_and_legacy_fallback(self) -> None:
        modern = (
            "MemTotal:       16384000 kB\n"
            "MemFree:         2000000 kB\n"
            "MemAvailable:    6384000 kB\n"
        )
        used, total = parse_linux_meminfo(modern)
        assert total == 16384000 * 1024
        assert used == 10000000 * 1024

        legacy = (
            "MemTotal:       8000000 kB\n"
            "MemFree:        1000000 kB\n"
            "Buffers:         500000 kB\n"
            "Cached:         1500000 kB\n"
        )
        l_used, l_total = parse_linux_meminfo(legacy)
        assert l_total == 8000000 * 1024
        assert l_used == 5000000 * 1024

        assert parse_linux_meminfo("") == (0, 0)
        assert parse_linux_meminfo("MemTotal: bogus kB\n") == (0, 0)

    def test_parse_linux_proc_stat_handles_spaces_and_nested_parens_in_comm(self) -> None:
        fields = ["S", "42"] + ["0"] * 9 + ["120", "30"] + ["0"] * 6 + ["98765"]
        line = f"101 (weird (proc) name) {' '.join(fields)}\n"
        entry = parse_linux_proc_stat_line(line)
        assert entry is not None
        assert entry.pid == 101
        assert entry.comm == "weird (proc) name"
        assert entry.ppid == 42
        assert entry.cpu_ticks == 150
        assert entry.starttime == 98765

        assert parse_linux_proc_stat_line("malformed line") is None
        assert parse_linux_proc_stat_line("101 (short) S 1 0\n") is None

    def test_parse_linux_status_rss_and_cgroup_cores(self) -> None:
        assert parse_linux_status_rss_bytes("Name:\tffmpeg\nVmRSS:\t204800 kB\n") == 204800 * 1024
        assert parse_linux_status_rss_bytes("Name:\tffmpeg\n") == 0
        assert parse_linux_status_rss_bytes("VmRSS:\tnotanumber kB\n") == 0

        assert parse_linux_cgroup_cpu_cores(host_cores=8, v2_cpu_max_text="200000 100000\n") == 2.0
        assert parse_linux_cgroup_cpu_cores(host_cores=8, v2_cpu_max_text="max 100000\n") == 8.0
        assert parse_linux_cgroup_cpu_cores(host_cores=8, v1_quota_text="400000", v1_period_text="100000") == 4.0
        assert parse_linux_cgroup_cpu_cores(host_cores=4, v1_quota_text="-1", v1_period_text="100000") == 4.0

    def test_parse_macos_ps_and_vm_stat(self) -> None:
        ps_out = (
            "  100     1   1.2  51200 /usr/bin/python3\n"
            "  200   100  85.4 409600 /opt/homebrew/bin/ffmpeg\n"
            "  201   100  12.0 102400 /Applications/MKVToolNix 90/mkvmerge\n"
            "  999     1  40.0 204800 /usr/local/bin/other-container\n"
            "  bad line skipped\n"
        )
        parsed = parse_macos_ps_output(ps_out)
        assert len(parsed) == 4
        assert parsed[1].pid == 200
        assert parsed[1].cpu_percent == 85.4
        assert parsed[1].rss_bytes == 409600 * 1024
        assert parsed[2].comm == "/Applications/MKVToolNix 90/mkvmerge"
        assert normalize_engine_name(parsed[2].comm) == "mkvmerge"

        vm_out = (
            "Mach Virtual Memory Statistics: (page size of 16384 bytes)\n"
            "Pages free:                                50000.\n"
            "Pages active:                             200000.\n"
            "Pages wired down:                         100000.\n"
            "Pages occupied by compressor:              50000.\n"
        )
        total = 16 * 1024**3
        used, out_total = parse_macos_vm_stat(vm_out, total)
        assert out_total == total
        assert used == 350000 * 16384
        assert parse_macos_vm_stat("", 0) == (0, 0)

    def test_resolve_existing_stat_path_walks_to_nearest_existing_ancestor(self, tmp_path: Path) -> None:
        deep_missing = tmp_path / "missing_a" / "missing_b" / "scratch"
        assert not deep_missing.exists()
        assert resolve_existing_stat_path(deep_missing) == tmp_path


class TestSystemMetricsServiceBehavior:
    """Guardrails #1, #2, #3 + Linux/macOS process tree aggregation & caching tests."""

    @pytest.mark.asyncio
    async def test_linux_process_tree_pid_reuse_guard_and_exited_pid_pruning(
        self, tmp_path: Path
    ) -> None:
        settings = _make_settings(tmp_path)
        db = DatabaseManager(settings.db_path)
        db.initialize()
        job_repo = JobRepository(db)
        user_settings = UserSettingsService(AppStateRepository(db))

        proc_root = tmp_path / "fake_proc"
        proc_root.mkdir()
        (proc_root / "meminfo").write_text(
            "MemTotal:       16000000 kB\nMemAvailable:    8000000 kB\n",
            encoding="utf-8",
        )
        # Sample 1 baseline: Host total = 10000 (active 2000, idle 8000)
        (proc_root / "stat").write_text("cpu  2000 0 0 8000 0 0 0 0\n", encoding="utf-8")
        # MKV Forge tree: python(10) -> nice(20) -> ffmpeg(30) + mkvmerge(40); unrelated PID 999
        _write_fake_proc_pid(proc_root, pid=10, comm="python3", ppid=1, utime=100, stime=0, starttime=1000, rss_kb=100_000)
        _write_fake_proc_pid(proc_root, pid=20, comm="nice", ppid=10, utime=5, stime=0, starttime=2000, rss_kb=2_000)
        _write_fake_proc_pid(proc_root, pid=30, comm="ffmpeg", ppid=20, utime=500, stime=100, starttime=3000, rss_kb=400_000)
        _write_fake_proc_pid(proc_root, pid=40, comm="mkvmerge", ppid=10, utime=50, stime=50, starttime=4000, rss_kb=150_000)
        _write_fake_proc_pid(proc_root, pid=999, comm="plex", ppid=1, utime=5000, stime=0, starttime=500, rss_kb=2_000_000)

        svc = SystemMetricsService(
            settings=settings,
            job_repo=job_repo,
            user_settings_service=user_settings,
            proc_root=proc_root,
            platform_name="linux",
            root_pid=10,
        )
        # Warmup baseline sample
        s1 = await svc.get_snapshot(force=True)
        assert s1.app_cpu_percent == 0.0
        assert s1.host_cpu_percent == 0.0
        assert s1.status == "busy"  # ffmpeg & mkvmerge are active
        assert len(svc._prev_proc_ticks) == 4  # Only tree PIDs 10, 20, 30, 40

        # Sample 2: Host delta = +1000 total (+600 active => 60% host CPU)
        # MKV Forge delta: python +10, nice +0, ffmpeg +350, mkvmerge +40 => +400 / 1000 = 40% app CPU!
        (proc_root / "stat").write_text("cpu  2600 0 0 8400 0 0 0 0\n", encoding="utf-8")
        _write_fake_proc_pid(proc_root, pid=10, comm="python3", ppid=1, utime=110, stime=0, starttime=1000, rss_kb=100_000)
        _write_fake_proc_pid(proc_root, pid=30, comm="ffmpeg", ppid=20, utime=800, stime=150, starttime=3000, rss_kb=420_000)
        _write_fake_proc_pid(proc_root, pid=40, comm="mkvmerge", ppid=10, utime=80, stime=60, starttime=4000, rss_kb=180_000)

        s2 = await svc.get_snapshot(force=True)
        assert s2.host_cpu_percent == 60.0
        assert s2.app_cpu_percent == 40.0
        assert s2.app_ram_bytes == (100_000 + 2_000 + 420_000 + 180_000) * 1024
        assert s2.host_ram_total_bytes == 16_000_000 * 1024
        assert s2.host_ram_used_bytes == 8_000_000 * 1024
        assert s2.host_ram_percent == 50.0
        assert 0.0 < s2.app_ram_percent < s2.host_ram_percent
        eng_by_name = {e.name: e for e in s2.engines}
        assert set(eng_by_name.keys()) == {"ffmpeg", "mkvmerge"}
        assert eng_by_name["ffmpeg"].cpu_percent == 35.0
        assert eng_by_name["ffmpeg"].ram_bytes == 420_000 * 1024
        assert eng_by_name["mkvmerge"].cpu_percent == 4.0

        # Sample 3 (Guardrail #2): mkvmerge(40) exits, AND PID 30 is REUSED by a brand-new ffprobe
        # with a DIFFERENT starttime=99999 and utime=5000! Must NOT produce a bogus delta spike,
        # and exited PID 40 + old (30, 3000) MUST be pruned from `_prev_proc_ticks`!
        shutil.rmtree(proc_root / "40")
        shutil.rmtree(proc_root / "20")
        _write_fake_proc_pid(proc_root, pid=30, comm="ffprobe", ppid=10, utime=5000, stime=0, starttime=99999, rss_kb=50_000)
        (proc_root / "stat").write_text("cpu  2700 0 0 9300 0 0 0 0\n", encoding="utf-8")

        s3 = await svc.get_snapshot(force=True)
        # Reused PID 30 has brand-new starttime -> delta is 0 (no spike!), app_cpu_percent == 0.0
        assert s3.app_cpu_percent == 0.0
        assert set(svc._prev_proc_ticks.keys()) == {(10, 1000), (30, 99999)}
        assert [e.name for e in s3.engines] == ["ffprobe"]

    @pytest.mark.asyncio
    async def test_guardrail1_cache_ttl_deduplicates_concurrent_samples_and_macos_collector(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        settings = _make_settings(tmp_path)
        db = DatabaseManager(settings.db_path)
        db.initialize()
        job_repo = JobRepository(db)

        svc = SystemMetricsService(
            settings=settings,
            job_repo=job_repo,
            platform_name="darwin",
            root_pid=100,
        )

        cmd_calls = {"ps": 0}

        def _fake_cmd(cmd: list[str]) -> str:
            if cmd[0] == "ps":
                cmd_calls["ps"] += 1
                return (
                    "  100     1   2.0  80000 /opt/homebrew/bin/python3.14\n"
                    "  200   100 120.0 300000 /opt/homebrew/bin/ffmpeg\n"
                    "  999     1  80.0 500000 /usr/local/bin/other\n"
                )
            if cmd[0] == "sysctl":
                return str(16 * 1024**3)
            if cmd[0] == "vm_stat":
                return (
                    "Mach Virtual Memory Statistics: (page size of 16384 bytes)\n"
                    "Pages active: 250000.\n"
                    "Pages wired down: 100000.\n"
                    "Pages occupied by compressor: 50000.\n"
                )
            return ""

        monkeypatch.setattr(svc, "_run_cmd_quiet", _fake_cmd)
        monkeypatch.setattr(os, "cpu_count", lambda: 4)

        # Two concurrent calls share the single cached sample (Guardrail #1)
        a, b = await asyncio.gather(svc.get_snapshot(), svc.get_snapshot())
        assert cmd_calls["ps"] == 1
        assert a.sampled_at == b.sampled_at
        assert a.platform == "darwin"
        assert a.status == "busy"
        # Host = (2 + 120 + 80) / 4 = 50.5%; App = (2 + 120) / 4 = 30.5%
        assert a.host_cpu_percent == 50.5
        assert a.app_cpu_percent == 30.5
        assert len(a.engines) == 1
        assert a.engines[0].name == "ffmpeg"
        assert a.engines[0].cpu_percent == 30.0
        assert a.engines[0].ram_bytes == 300_000 * 1024

    @pytest.mark.asyncio
    async def test_guardrail3_missing_scratch_dir_falls_back_and_handles_oserror(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        missing_scratch = tmp_path / "never_created_yet" / "stage1"
        settings = _make_settings(tmp_path, scratch_dir=missing_scratch)
        db = DatabaseManager(settings.db_path)
        db.initialize()
        job_repo = JobRepository(db)

        svc = SystemMetricsService(
            settings=settings,
            job_repo=job_repo,
            platform_name="other",
        )

        # Missing scratch dir MUST fall back cleanly to nearest existing parent without raising
        snap = await svc.get_snapshot(force=True)
        assert snap.scratch is not None
        assert snap.scratch.path_label == "Scratch"
        assert snap.scratch.total_bytes > 0

        # Simulate low free space (< 20 GiB) -> is_low=True & should_display=True
        monkeypatch.setattr(
            shutil,
            "disk_usage",
            lambda _p: SimpleNamespace(
                total=100 * 1024**3,
                used=90 * 1024**3,
                free=10 * 1024**3,
            ),
        )
        snap_low = await svc.get_snapshot(force=True)
        assert snap_low.scratch is not None
        assert snap_low.scratch.is_low is True
        assert snap_low.scratch.should_display is True

        # Simulate OSError on disk_usage -> scratch=None cleanly (never fails endpoint!)
        def _raise_oserror(_p: Any) -> Any:
            raise OSError("stale NFS handle")

        monkeypatch.setattr(shutil, "disk_usage", _raise_oserror)
        snap_err = await svc.get_snapshot(force=True)
        assert snap_err.scratch is None


class TestSystemMetricsControllerFrontendVM:
    """Node VM tests verifying adaptive polling, visibility pause, and bar clamping."""

    @pytest.mark.skipif(shutil.which("node") is None, reason="Node.js runtime not installed")
    def test_system_metrics_controller_polling_visibility_and_formatters(self) -> None:
        script = f"""
const fs = require("fs");
const vm = require("vm");
const assert = require("assert");

let fetchCount = 0;
let nextMetrics = {{
  status: "idle",
  cpu_cores: 4,
  app_cpu_percent: 1.2,
  host_cpu_percent: 18.0,
  app_ram_bytes: 120 * 1024 * 1024,
  app_ram_percent: 0.8,
  host_ram_used_bytes: 6 * 1024 * 1024 * 1024,
  host_ram_total_bytes: 16 * 1024 * 1024 * 1024,
  host_ram_percent: 37.5,
  engines: [],
  active_jobs_count: 0,
  queued_jobs_count: 0,
  scratch: {{ path_label: "Scratch", free_bytes: 50 * 1024 * 1024 * 1024, total_bytes: 100 * 1024 * 1024 * 1024, used_percent: 50, is_separate_mount: true, is_low: false, should_display: true }},
}};

const scheduledTimers = [];
let timerSeq = 1;
const sandbox = {{
  window: null,
  document: {{ visibilityState: "visible" }},
  setTimeout(fn, delay) {{
    const id = timerSeq++;
    scheduledTimers.push({{ id, fn, delay, cleared: false }});
    return id;
  }},
  clearTimeout(id) {{
    const t = scheduledTimers.find((x) => x.id === id);
    if (t) t.cleared = true;
  }},
  MKVForgeApi: {{
    async getSystemMetrics() {{
      fetchCount += 1;
      return JSON.parse(JSON.stringify(nextMetrics));
    }},
  }},
}};
sandbox.window = sandbox;
vm.createContext(sandbox);
vm.runInContext(fs.readFileSync({json.dumps(str(CONSTANTS_JS))}, "utf8"), sandbox);
vm.runInContext(fs.readFileSync({json.dumps(str(FORMATTERS_JS))}, "utf8"), sandbox);
vm.runInContext(fs.readFileSync({json.dumps(str(METRICS_CTRL_JS))}, "utf8"), sandbox);

const SMC = sandbox.MKVForgeSystemMetricsController;

// Pure helper assertions (compare primitives cleanly across VM realm)
const b1 = SMC.computeStackedBarWidths(60, 40);
assert.strictEqual(b1.appWidthPct, 40);
assert.strictEqual(b1.hostWidthPct, 40);
const b2 = SMC.computeStackedBarWidths(-5, 120);
assert.strictEqual(b2.appWidthPct, 0);
assert.strictEqual(b2.hostWidthPct, 100);

// 3-segment bar math + Detail #1 (1px seam ONLY when both app > 0 and other > 0)
const segBoth = SMC.computeSegmentedBars(34, 58);
assert.strictEqual(segBoth.appWidthPct, 34);
assert.strictEqual(segBoth.otherWidthPct, 24);
assert.strictEqual(segBoth.freeWidthPct, 42);
assert.strictEqual(segBoth.showSeam, true);

const segAppZero = SMC.computeSegmentedBars(0, 40);
assert.strictEqual(segAppZero.appWidthPct, 0);
assert.strictEqual(segAppZero.otherWidthPct, 40);
assert.strictEqual(segAppZero.freeWidthPct, 60);
assert.strictEqual(segAppZero.showSeam, false);

const segOtherZero = SMC.computeSegmentedBars(50, 50);
assert.strictEqual(segOtherZero.appWidthPct, 50);
assert.strictEqual(segOtherZero.otherWidthPct, 0);
assert.strictEqual(segOtherZero.freeWidthPct, 50);
assert.strictEqual(segOtherZero.showSeam, false);

// Option 2 pressure tiers: normal (<85), warn (>=85), critical (>=95)
assert.strictEqual(SMC.getHostPressureLevel(42), "normal");
assert.strictEqual(SMC.hostSegmentBgClass("normal"), "bg-ink-secondary/60");
assert.strictEqual(SMC.getHostPressureLevel(85), "warn");
assert.strictEqual(SMC.hostSegmentBgClass("warn"), "bg-[var(--color-status-warn)]");
assert.strictEqual(SMC.getHostPressureLevel(95), "critical");
assert.strictEqual(SMC.hostSegmentBgClass("critical"), "bg-[var(--color-status-err)]");
assert.strictEqual(SMC.isMetricsRoute("dashboard"), true);
assert.strictEqual(SMC.isMetricsRoute("jobs"), true);
assert.strictEqual(SMC.isMetricsRoute("library"), false);
assert.strictEqual(SMC.computePollIntervalMs(true), 2500);
assert.strictEqual(SMC.computePollIntervalMs(false), 10000);
const pill = SMC.formatEnginePill({{ name: "ffmpeg", count: 2, cpu_percent: 46.2, ram_bytes: 512 * 1024 * 1024 }}, sandbox.MKVForgeFormatters.formatBytes);
assert.ok(pill.includes("ffmpeg ×2") && pill.includes("46%") && pill.includes("512"));

const app = {{
  route: "dashboard",
  isLoginRequired: false,
  isJobRunning: false,
  isScanRunning: false,
  systemMetrics: null,
  systemMetricsLoaded: false,
  _systemMetricsTimer: null,
  _systemMetricsInFlight: false,
  ...SMC.createMethods(),
}};

(async () => {{
  // 1. Dashboard visible + idle -> immediate fetch + schedules 10s idle timer
  app.syncSystemMetricsPolling({{ immediate: true }});
  await new Promise((r) => setImmediate(r));
  assert.strictEqual(fetchCount, 1);
  assert.strictEqual(app.isSystemMetricsBusy(), false);
  const idleTimer = scheduledTimers[scheduledTimers.length - 1];
  assert.strictEqual(idleTimer.delay, 10000);
  assert.ok(app.metricsCpuLabel().includes("1.2%") && app.metricsCpuLabel().includes("Host 18%"));
  assert.ok(app.metricsScratchLabel().includes("Scratch:"));
  const cpuTip = app.metricsCpuTooltip();
  assert.ok(cpuTip.includes("MKV Forge:") && cpuTip.includes("Other host:") && cpuTip.includes("Free:") && cpuTip.includes("Total:"));
  const ramTip = app.metricsRamTooltip();
  assert.ok(ramTip.includes("MKV Forge:") && ramTip.includes("Other host:") && ramTip.includes("Free:") && ramTip.includes("Total:"));

  // 2. Switch to busy -> next scheduled timer uses 2.5s cadence
  nextMetrics.status = "busy";
  nextMetrics.engines = [{{ name: "ffmpeg", count: 1, cpu_percent: 45, ram_bytes: 300 * 1024 * 1024 }}];
  app.syncSystemMetricsPolling({{ immediate: true }});
  await new Promise((r) => setImmediate(r));
  assert.strictEqual(fetchCount, 2);
  assert.strictEqual(app.isSystemMetricsBusy(), true);
  assert.strictEqual(scheduledTimers[scheduledTimers.length - 1].delay, 2500);

  // 3. Hide tab -> timer cleared, zero new fetches
  sandbox.document.visibilityState = "hidden";
  app.syncSystemMetricsPolling({{ immediate: true }});
  assert.strictEqual(app._systemMetricsTimer, null);
  assert.strictEqual(fetchCount, 2);

  // 4. Visible again on non-metrics route (library) -> stays stopped
  sandbox.document.visibilityState = "visible";
  app.route = "library";
  app.syncSystemMetricsPolling({{ immediate: true }});
  assert.strictEqual(app._systemMetricsTimer, null);
  assert.strictEqual(fetchCount, 2);

  // 5. Navigate to Jobs -> immediately resumes polling
  app.route = "jobs";
  app.syncSystemMetricsPolling({{ immediate: true }});
  await new Promise((r) => setImmediate(r));
  assert.strictEqual(fetchCount, 3);
  assert.notStrictEqual(app._systemMetricsTimer, null);
}})().catch((err) => {{
  console.error(err);
  process.exit(1);
}});
"""
        proc = subprocess.run(
            ["node", "-e", script],
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode == 0, f"Node VM test failed:\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
