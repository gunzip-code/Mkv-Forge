/* Pure multi-lane active job state reducers and presentation helpers. */

(function () {
  "use strict";

  const C = window.MKVForgeConstants;

  const TERMINAL_STATUSES = Object.freeze([
    C.STATUSES.COMPLETED,
    C.STATUSES.FAILED,
    C.STATUSES.CANCELLED,
  ]);

  function normalizeLane(lane) {
    const cleaned = String(lane || "")
      .trim()
      .toLowerCase();
    return cleaned === C.JOB_LANES.IO ? C.JOB_LANES.IO : C.JOB_LANES.MEDIA;
  }

  function laneLabel(lane) {
    return C.JOB_LANES.LABELS[normalizeLane(lane)];
  }

  function laneOrder(lane) {
    return normalizeLane(lane) === C.JOB_LANES.MEDIA ? 0 : 1;
  }

  function clampPercent(value) {
    const num = Number(value);
    if (!Number.isFinite(num)) return C.JOB_UI.MIN_PROGRESS_PCT;
    return Math.max(
      C.JOB_UI.MIN_PROGRESS_PCT,
      Math.min(C.JOB_UI.MAX_PROGRESS_PCT, Math.round(num))
    );
  }

  function _normalizeActiveEntry(raw, fallback) {
    const base = fallback || {};
    const jobId = raw.job_id || raw.id || base.job_id || null;
    if (!jobId) return null;
    const lane = normalizeLane(raw.lane !== undefined ? raw.lane : base.lane);
    const stage = raw.stage !== undefined ? raw.stage : base.stage ?? null;
    const stageLabel =
      raw.stage_label !== undefined && raw.stage_label !== null
        ? raw.stage_label
        : base.stage_label || stage || (lane === C.JOB_LANES.IO ? "Copying file" : "Processing job");
    const rawPct =
      raw.percent !== undefined
        ? raw.percent
        : raw.progress !== undefined
        ? raw.progress
        : base.percent;
    return {
      job_id: jobId,
      filepath: raw.filepath || base.filepath || "",
      lane,
      lane_label: laneLabel(lane),
      stage,
      stage_label: stageLabel,
      percent: clampPercent(rawPct),
      speed: raw.speed !== undefined ? raw.speed : base.speed ?? null,
      eta: raw.eta !== undefined ? raw.eta : base.eta ?? null,
      status: raw.status || base.status || C.STATUSES.RUNNING,
    };
  }

  function buildActiveJobsList(liveJobsById, jobsState, legacyLiveJob) {
    const merged = {};
    const restActiveList =
      jobsState && Array.isArray(jobsState.active_jobs) && jobsState.active_jobs.length > 0
        ? jobsState.active_jobs
        : jobsState && jobsState.active
        ? [jobsState.active]
        : [];

    for (const item of restActiveList) {
      if (!item || !item.id) continue;
      merged[item.id] = _normalizeActiveEntry(
        {
          job_id: item.id,
          filepath: item.filepath,
          lane: item.lane,
          stage: item.stage,
          stage_label: item.stage || null,
          percent: item.progress,
          status: C.STATUSES.RUNNING,
        },
        null
      );
    }

    if (liveJobsById && typeof liveJobsById === "object") {
      for (const key of Object.keys(liveJobsById)) {
        const entry = liveJobsById[key];
        if (!entry || entry.status !== C.STATUSES.RUNNING) continue;
        const normalized = _normalizeActiveEntry(entry, merged[key]);
        if (normalized) {
          merged[normalized.job_id] = normalized;
        }
      }
    }

    // Backwards-compatible fallback if a caller/test only populated legacy `liveJob`
    if (
      Object.keys(merged).length === 0 &&
      legacyLiveJob &&
      legacyLiveJob.status === C.STATUSES.RUNNING &&
      legacyLiveJob.job_id
    ) {
      const normalized = _normalizeActiveEntry(legacyLiveJob, null);
      if (normalized) {
        merged[normalized.job_id] = normalized;
      }
    }

    return Object.values(merged).sort((a, b) => {
      const laneDiff = laneOrder(a.lane) - laneOrder(b.lane);
      if (laneDiff !== 0) return laneDiff;
      return String(a.job_id).localeCompare(String(b.job_id));
    });
  }

  function applySseEventToActiveMap(currentMap, payload) {
    const prev = currentMap && typeof currentMap === "object" ? currentMap : {};
    if (!payload || typeof payload !== "object") {
      return { nextMap: { ...prev }, startedNewJob: false, terminalJob: null, isSnapshot: false };
    }

    if (Array.isArray(payload.active_jobs)) {
      const rebuilt = {};
      for (const snap of payload.active_jobs) {
        if (!snap || typeof snap !== "object") continue;
        const normalized = _normalizeActiveEntry(snap, prev[snap.job_id]);
        if (normalized && normalized.status === C.STATUSES.RUNNING) {
          rebuilt[normalized.job_id] = normalized;
        }
      }
      if (
        Object.keys(rebuilt).length === 0 &&
        payload.status === C.STATUSES.RUNNING &&
        payload.job_id
      ) {
        const single = _normalizeActiveEntry(payload, prev[payload.job_id]);
        if (single) {
          rebuilt[single.job_id] = single;
        }
      }
      const startedNewJob = Object.keys(rebuilt).some((id) => !prev[id]);
      return { nextMap: rebuilt, startedNewJob, terminalJob: null, isSnapshot: true };
    }

    const nextMap = { ...prev };
    const jobId = payload.job_id || null;
    if (!jobId) {
      return { nextMap, startedNewJob: false, terminalJob: null, isSnapshot: false };
    }

    if (payload.status === C.STATUSES.RUNNING) {
      const wasTracked = Boolean(prev[jobId]);
      const normalized = _normalizeActiveEntry(payload, prev[jobId]);
      if (normalized) {
        nextMap[jobId] = normalized;
      }
      return { nextMap, startedNewJob: !wasTracked, terminalJob: null, isSnapshot: false };
    }

    if (TERMINAL_STATUSES.includes(payload.status)) {
      const prior = prev[jobId] || null;
      delete nextMap[jobId];
      const terminalJob = {
        job_id: jobId,
        filepath: payload.filepath || (prior && prior.filepath) || "",
        lane: normalizeLane(payload.lane !== undefined ? payload.lane : prior && prior.lane),
        status: payload.status,
        error_message: payload.error_message || null,
        wasTracked: Boolean(prior),
      };
      return { nextMap, startedNewJob: false, terminalJob, isSnapshot: false };
    }

    return { nextMap, startedNewJob: false, terminalJob: null, isSnapshot: false };
  }

  function syncActiveMapFromJobsState(currentMap, jobsState) {
    const prev = currentMap && typeof currentMap === "object" ? currentMap : {};
    const restActiveList =
      jobsState && Array.isArray(jobsState.active_jobs)
        ? jobsState.active_jobs
        : jobsState && jobsState.active
        ? [jobsState.active]
        : [];

    const next = {};
    for (const item of restActiveList) {
      if (!item || !item.id) continue;
      const existing = prev[item.id] || null;
      if (existing) {
        next[item.id] = {
          ...existing,
          filepath: item.filepath || existing.filepath,
          lane: normalizeLane(item.lane || existing.lane),
          lane_label: laneLabel(item.lane || existing.lane),
        };
      } else {
        const normalized = _normalizeActiveEntry(
          {
            job_id: item.id,
            filepath: item.filepath,
            lane: item.lane,
            stage: item.stage,
            stage_label: item.stage || null,
            percent: item.progress,
            status: C.STATUSES.RUNNING,
          },
          null
        );
        if (normalized) {
          next[item.id] = normalized;
        }
      }
    }
    return next;
  }

  function resolveFileJobStatus(file, activeJobs, queuedJobs) {
    if (!file || !file.filepath) return null;
    const target = file.filepath;

    const runningList = Array.isArray(activeJobs) ? activeJobs : [];
    const activeMatch = runningList.find((item) => item && item.filepath === target);
    if (activeMatch) {
      return {
        state: C.STATUSES.RUNNING,
        jobId: activeMatch.job_id,
        lane: normalizeLane(activeMatch.lane),
        laneLabel: laneLabel(activeMatch.lane),
        percent: clampPercent(activeMatch.percent),
        stageLabel: activeMatch.stage_label || "Processing job",
        speed: activeMatch.speed || null,
        eta: activeMatch.eta || null,
      };
    }

    const queuedList = Array.isArray(queuedJobs) ? queuedJobs : [];
    const qIndex = queuedList.findIndex((item) => item && item.filepath === target);
    if (qIndex >= 0) {
      const qItem = queuedList[qIndex];
      return {
        state: C.STATUSES.QUEUED,
        jobId: qItem.id,
        lane: normalizeLane(qItem.lane),
        laneLabel: laneLabel(qItem.lane),
        queuePos: qIndex + 1,
        percent: C.JOB_UI.MIN_PROGRESS_PCT,
        stageLabel: "Queued",
        speed: null,
        eta: null,
      };
    }

    return null;
  }

  function formatActiveBadgeText(activeJobs, queuedCount) {
    const running = Array.isArray(activeJobs) ? activeJobs : [];
    if (running.length > 1) {
      return `${running.length} active`;
    }
    if (running.length === 1) {
      return `${clampPercent(running[0].percent)}%`;
    }
    const qCount = Math.max(0, Number(queuedCount) || 0);
    if (qCount > 0) {
      return `${qCount}Q`;
    }
    return "";
  }

  function formatGlobalPillSummary(activeJobs) {
    const running = Array.isArray(activeJobs) ? activeJobs : [];
    if (running.length === 0) {
      return { title: "", text: "", percent: 0 };
    }
    if (running.length === 1) {
      const job = running[0];
      const pct = clampPercent(job.percent);
      const speedPart = job.speed ? ` (${job.speed})` : "";
      return {
        title: "Active Job",
        text: `${job.stage_label || "Processing job"} — ${pct}%${speedPart}`,
        percent: pct,
      };
    }
    const parts = running.map(
      (job) => `${laneLabel(job.lane)} ${clampPercent(job.percent)}%`
    );
    const totalPct = running.reduce((acc, job) => acc + clampPercent(job.percent), 0);
    return {
      title: `${running.length} Active Jobs`,
      text: parts.join(" • "),
      percent: clampPercent(totalPct / running.length),
    };
  }

  function formatJobMetaLine(job) {
    if (!job) return "Running…";
    const parts = [job.speed, job.eta ? `ETA ${job.eta}` : null].filter(Boolean);
    return parts.length > 0 ? parts.join(" • ") : "Running…";
  }

  function appendJobLogLine(logsByJobId, jobId, line, maxLines) {
    if (!jobId || !line) return logsByJobId || {};
    const limit = Math.max(1, Number(maxLines) || C.EDITOR.MAX_CLIENT_LOG_LINES);
    const current =
      logsByJobId && Array.isArray(logsByJobId[jobId]) ? logsByJobId[jobId] : [];
    const nextList = current.concat([line]);
    return {
      ...(logsByJobId || {}),
      [jobId]: nextList.length > limit ? nextList.slice(-limit) : nextList,
    };
  }

  window.MKVForgeJobLanes = Object.freeze({
    normalizeLane,
    laneLabel,
    laneOrder,
    clampPercent,
    buildActiveJobsList,
    applySseEventToActiveMap,
    syncActiveMapFromJobsState,
    resolveFileJobStatus,
    formatActiveBadgeText,
    formatGlobalPillSummary,
    formatJobMetaLine,
    appendJobLogLine,
  });
})();
