/**
 * System & Engine Telemetry controller (Hybrid Dashboard strip + Jobs live engine pills).
 *
 * Manages visibility-aware, route-scoped adaptive polling against GET /api/system/metrics:
 * - Polls ONLY on Dashboard or Jobs while `document.visibilityState === "visible"`.
 * - 2.5s cadence when busy (active jobs, active engines, or scan running); 10s when idle.
 * - Immediately halts on hidden tab or navigation away; refreshes immediately on return.
 * - Computes 3-segment bar proportions (`MKV Forge` | `Other Host` | `Free`) with exact
 *   pressure thresholds (Normal / Warn >= 85% / Critical >= 95%) and conditional 1px seam.
 */
(function initSystemMetricsController(global) {
  "use strict";

  const C = global.MKVForgeConstants;
  const Api = global.MKVForgeApi;

  const MAX_PERCENT = 100;
  const MIN_PERCENT = 0;
  const PRESSURE_NORMAL = "normal";
  const PRESSURE_WARN = "warn";
  const PRESSURE_CRITICAL = "critical";

  function clampPercent(value, upper = MAX_PERCENT) {
    const num = Number(value);
    if (!Number.isFinite(num) || num <= MIN_PERCENT) return MIN_PERCENT;
    const cap = Math.max(MIN_PERCENT, Math.min(MAX_PERCENT, Number(upper)));
    if (num >= cap) return Math.round(cap * 10) / 10;
    return Math.round(num * 10) / 10;
  }

  function computeSegmentedBars(appPercent, hostPercent) {
    const hostWidthPct = clampPercent(hostPercent, MAX_PERCENT);
    const appWidthPct = clampPercent(appPercent, hostWidthPct);
    const otherWidthPct = clampPercent(hostWidthPct - appWidthPct, MAX_PERCENT - appWidthPct);
    const freeWidthPct = clampPercent(MAX_PERCENT - hostWidthPct, MAX_PERCENT);
    return {
      appWidthPct,
      otherWidthPct,
      freeWidthPct,
      hostWidthPct,
      showSeam: appWidthPct > MIN_PERCENT && otherWidthPct > MIN_PERCENT,
    };
  }

  function computeStackedBarWidths(appPercent, hostPercent) {
    const seg = computeSegmentedBars(appPercent, hostPercent);
    return { appWidthPct: seg.appWidthPct, hostWidthPct: seg.hostWidthPct };
  }

  function getHostPressureLevel(hostPercent) {
    const clamped = clampPercent(hostPercent, MAX_PERCENT);
    if (clamped >= C.SYSTEM_METRICS.CRIT_PERCENT) return PRESSURE_CRITICAL;
    if (clamped >= C.SYSTEM_METRICS.WARN_PERCENT) return PRESSURE_WARN;
    return PRESSURE_NORMAL;
  }

  function hostSegmentBgClass(pressureLevel) {
    if (pressureLevel === PRESSURE_CRITICAL) return "bg-[var(--color-status-err)]";
    if (pressureLevel === PRESSURE_WARN) return "bg-[var(--color-status-warn)]";
    return "bg-ink-secondary/60";
  }

  function hostMetricTextClass(pressureLevel) {
    if (pressureLevel === PRESSURE_CRITICAL) return "text-[var(--color-status-err)] font-semibold";
    if (pressureLevel === PRESSURE_WARN) return "text-[var(--color-status-warn)] font-semibold";
    return "text-ink-primary";
  }

  function isMetricsRoute(route) {
    return route === C.ROUTES.DASHBOARD || route === C.ROUTES.JOBS;
  }

  function computePollIntervalMs(isBusy) {
    return isBusy
      ? C.SYSTEM_METRICS.POLL_BUSY_MS
      : C.SYSTEM_METRICS.POLL_IDLE_MS;
  }

  function formatPercentCompact(value) {
    const clamped = clampPercent(value, MAX_PERCENT);
    if (clamped >= 10 || clamped === 0) return `${Math.round(clamped)}%`;
    return `${clamped.toFixed(1)}%`;
  }

  function formatEnginePill(engine, formatBytesFn) {
    if (!engine || !engine.name) return "";
    const countPrefix = Number(engine.count) > 1 ? ` ×${Number(engine.count)}` : "";
    const cpuPart = formatPercentCompact(engine.cpu_percent || 0);
    const ramBytes = Number(engine.ram_bytes || 0);
    const ramPart =
      ramBytes > 0 && typeof formatBytesFn === "function"
        ? ` · ${formatBytesFn(ramBytes)}`
        : "";
    return `${engine.name}${countPrefix} · ${cpuPart}${ramPart}`;
  }

  function isDocumentVisible() {
    if (typeof document === "undefined") return true;
    return document.visibilityState !== "hidden";
  }

  function createMethods() {
    return {
      isSystemMetricsBusy() {
        const m = this.systemMetrics;
        const hasEngines = Boolean(m && Array.isArray(m.engines) && m.engines.length > 0);
        const busyStatus = Boolean(m && m.status === C.SYSTEM_METRICS.STATUS_BUSY);
        return Boolean(busyStatus || hasEngines || this.isJobRunning || this.isScanRunning);
      },

      stopSystemMetricsPolling() {
        if (this._systemMetricsTimer !== null && this._systemMetricsTimer !== undefined) {
          clearTimeout(this._systemMetricsTimer);
          this._systemMetricsTimer = null;
        }
      },

      async loadSystemMetrics() {
        if (this.isLoginRequired || this._systemMetricsInFlight) return;
        this._systemMetricsInFlight = true;
        try {
          const data = await Api.getSystemMetrics();
          if (data && typeof data === "object") {
            this.systemMetrics = data;
            this.systemMetricsLoaded = true;
          }
        } catch (_err) {
          // Silent on background poll errors to avoid toast noise
        } finally {
          this._systemMetricsInFlight = false;
        }
      },

      syncSystemMetricsPolling({ immediate = false } = {}) {
        this.stopSystemMetricsPolling();
        if (
          this.isLoginRequired ||
          !isDocumentVisible() ||
          !isMetricsRoute(this.route)
        ) {
          return;
        }

        const scheduleNext = () => {
          this.stopSystemMetricsPolling();
          if (
            this.isLoginRequired ||
            !isDocumentVisible() ||
            !isMetricsRoute(this.route)
          ) {
            return;
          }
          const delayMs = computePollIntervalMs(this.isSystemMetricsBusy());
          this._systemMetricsTimer = setTimeout(async () => {
            this._systemMetricsTimer = null;
            if (
              this.isLoginRequired ||
              !isDocumentVisible() ||
              !isMetricsRoute(this.route)
            ) {
              return;
            }
            await this.loadSystemMetrics();
            scheduleNext();
          }, delayMs);
        };

        if (immediate || !this.systemMetricsLoaded) {
          this.loadSystemMetrics().finally(() => {
            scheduleNext();
          });
        } else {
          scheduleNext();
        }
      },

      metricsCpuBars() {
        const m = this.systemMetrics;
        if (!m) {
          return {
            appWidthPct: 0,
            otherWidthPct: 0,
            freeWidthPct: MAX_PERCENT,
            hostWidthPct: 0,
            showSeam: false,
          };
        }
        return computeSegmentedBars(m.app_cpu_percent, m.host_cpu_percent);
      },

      metricsRamBars() {
        const m = this.systemMetrics;
        if (!m) {
          return {
            appWidthPct: 0,
            otherWidthPct: 0,
            freeWidthPct: MAX_PERCENT,
            hostWidthPct: 0,
            showSeam: false,
          };
        }
        return computeSegmentedBars(m.app_ram_percent, m.host_ram_percent);
      },

      metricsCpuPressureLevel() {
        const m = this.systemMetrics;
        return getHostPressureLevel(m ? m.host_cpu_percent : 0);
      },

      metricsRamPressureLevel() {
        const m = this.systemMetrics;
        return getHostPressureLevel(m ? m.host_ram_percent : 0);
      },

      metricsCpuOtherBarClass() {
        return hostSegmentBgClass(this.metricsCpuPressureLevel());
      },

      metricsRamOtherBarClass() {
        return hostSegmentBgClass(this.metricsRamPressureLevel());
      },

      metricsCpuTextClass() {
        return hostMetricTextClass(this.metricsCpuPressureLevel());
      },

      metricsRamTextClass() {
        return hostMetricTextClass(this.metricsRamPressureLevel());
      },

      metricsHostCpuHigh() {
        return this.metricsCpuPressureLevel() !== PRESSURE_NORMAL;
      },

      metricsHostRamHigh() {
        return this.metricsRamPressureLevel() !== PRESSURE_NORMAL;
      },

      metricsCpuLabel() {
        const m = this.systemMetrics;
        if (!m) return "CPU —";
        return `${formatPercentCompact(m.app_cpu_percent)} (Host ${formatPercentCompact(m.host_cpu_percent)})`;
      },

      metricsCpuTooltip() {
        const m = this.systemMetrics;
        if (!m) return "MKV Forge vs. Host Total CPU usage";
        const seg = computeSegmentedBars(m.app_cpu_percent, m.host_cpu_percent);
        const cores = Number(m.cpu_cores || 1);
        const coreLabel = Number.isInteger(cores) ? `${cores}` : cores.toFixed(1);
        return `MKV Forge: ${formatPercentCompact(seg.appWidthPct)} · Other host: ${formatPercentCompact(seg.otherWidthPct)} · Free: ${formatPercentCompact(seg.freeWidthPct)} (Total: ${formatPercentCompact(seg.hostWidthPct)} of ${coreLabel} cores)`;
      },

      metricsRamLabel() {
        const m = this.systemMetrics;
        const Fmt = global.MKVForgeFormatters;
        if (!m || !Fmt) return "RAM —";
        const appStr = Fmt.formatBytes(m.app_ram_bytes || 0);
        if (!m.host_ram_total_bytes) return appStr;
        const hostUsedStr = Fmt.formatBytes(m.host_ram_used_bytes || 0);
        const hostTotalStr = Fmt.formatBytes(m.host_ram_total_bytes || 0);
        return `${appStr} (Host ${hostUsedStr} / ${hostTotalStr})`;
      },

      metricsRamTooltip() {
        const m = this.systemMetrics;
        const Fmt = global.MKVForgeFormatters;
        if (!m || !Fmt) return "MKV Forge vs. Host Total memory usage";
        const appBytes = Math.max(0, Number(m.app_ram_bytes || 0));
        const appStr = Fmt.formatBytes(appBytes);
        const totalBytes = Math.max(0, Number(m.host_ram_total_bytes || 0));
        if (!totalBytes) return `MKV Forge: ${appStr}`;
        const hostUsed = Math.min(totalBytes, Math.max(appBytes, Number(m.host_ram_used_bytes || 0)));
        const otherBytes = Math.max(0, hostUsed - appBytes);
        const freeBytes = Math.max(0, totalBytes - hostUsed);
        return `MKV Forge: ${appStr} · Other host: ${Fmt.formatBytes(otherBytes)} · Free: ${Fmt.formatBytes(freeBytes)} (Total: ${Fmt.formatBytes(hostUsed)} / ${Fmt.formatBytes(totalBytes)} · ${formatPercentCompact(m.host_ram_percent)})`;
      },

      metricsEnginePillLabel(engine) {
        const Fmt = global.MKVForgeFormatters;
        return formatEnginePill(engine, Fmt ? Fmt.formatBytes : null);
      },

      metricsScratchLabel() {
        const sc = this.systemMetrics && this.systemMetrics.scratch;
        const Fmt = global.MKVForgeFormatters;
        if (!sc || !sc.should_display || !Fmt) return "";
        return `${sc.path_label}: ${Fmt.formatBytes(sc.free_bytes || 0)} free`;
      },
    };
  }

  global.MKVForgeSystemMetricsController = Object.freeze({
    clampPercent,
    computeSegmentedBars,
    computeStackedBarWidths,
    getHostPressureLevel,
    hostSegmentBgClass,
    hostMetricTextClass,
    isMetricsRoute,
    computePollIntervalMs,
    formatPercentCompact,
    formatEnginePill,
    createMethods,
  });
})(window);
