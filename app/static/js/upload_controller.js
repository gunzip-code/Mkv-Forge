/**
 * Resumable Single, Multi-File & Recursive Folder Upload controller.
 *
 * Key guarantees:
 * - Sequential user-configurable chunks (8 / 16 / 32 MiB) per file via XMLHttpRequest
 *   (byte-level progress, speed, ETA, instant abort, Cloudflare/Nginx safe).
 * - User-configurable upload concurrency (1 / 2 / 4 / 6 / 7 / 8, default 6, no size cap).
 * - Resilience: per-chunk timeout & retry with backoff + server offset resync (GET /status),
 *   auto-pause on offline / 401 auth expiry without discarding server sessions,
 *   optional Screen Wake Lock while active, and Interrupted Uploads recovery across tab/mobile kills.
 */
(function initUploadController(global) {
  "use strict";

  const C = global.MKVForgeConstants;
  const Api = global.MKVForgeApi;

  const IGNORED_OS_FILENAMES = new Set([
    ".ds_store",
    "thumbs.db",
    "desktop.ini",
  ]);
  const TRANSIENT_HTTP_STATUSES = new Set([0, 408, 429, 502, 503, 504]);
  const RETRY_BACKOFF_MS = [1000, 2000, 4000, 8000];
  const SPEED_EMA_ALPHA = 0.3;
  const MIN_ELAPSED_SEC_FOR_SPEED = 0.15;

  let _localIdSeq = 1;

  function shouldIgnoreDroppedFilename(rawName) {
    const cleaned = String(rawName || "").trim();
    if (!cleaned) return true;
    const lower = cleaned.toLowerCase();
    if (IGNORED_OS_FILENAMES.has(lower)) return true;
    if (cleaned.startsWith(".") || cleaned.startsWith("._")) return true;
    if (lower.includes(C.EDITOR.TEMP_FILE_MARKER)) return true;
    return false;
  }

  function joinUploadFolder(baseFolder, relSubdir) {
    const baseSegs = String(baseFolder || "/")
      .replace(/\\/g, "/")
      .split("/")
      .map((s) => s.trim())
      .filter((s) => s && s !== "." && s !== "..");
    const subSegs = String(relSubdir || "")
      .replace(/\\/g, "/")
      .split("/")
      .map((s) => s.trim())
      .filter((s) => s && s !== "." && s !== ".." && !s.startsWith("."));
    const merged = [...baseSegs, ...subSegs];
    return merged.length === 0 ? "/" : `/${merged.join("/")}`;
  }

  function _readDirectoryEntriesAll(dirReader) {
    return new Promise((resolve) => {
      const collected = [];
      const readBatch = () => {
        dirReader.readEntries(
          (entries) => {
            if (!entries || entries.length === 0) {
              resolve(collected);
              return;
            }
            for (const entry of entries) collected.push(entry);
            readBatch();
          },
          () => resolve(collected)
        );
      };
      readBatch();
    });
  }

  async function _walkWebkitEntry(entry, relSubdir, out) {
    if (!entry) return;
    if (entry.isFile) {
      if (shouldIgnoreDroppedFilename(entry.name)) return;
      const file = await new Promise((resolve) => {
        entry.file(
          (f) => resolve(f),
          () => resolve(null)
        );
      });
      if (file) {
        out.push({ file, relativeFolder: relSubdir });
      }
      return;
    }
    if (entry.isDirectory) {
      if (shouldIgnoreDroppedFilename(entry.name)) return;
      const nextSubdir = relSubdir ? `${relSubdir}/${entry.name}` : entry.name;
      const reader = entry.createReader();
      const children = await _readDirectoryEntriesAll(reader);
      for (const child of children) {
        await _walkWebkitEntry(child, nextSubdir, out);
      }
    }
  }

  async function extractDroppedEntries(dataTransfer) {
    const out = [];
    if (!dataTransfer) return out;
    const items = dataTransfer.items;
    if (items && items.length > 0 && typeof items[0].webkitGetAsEntry === "function") {
      const topEntries = [];
      for (let i = 0; i < items.length; i += 1) {
        const entry = items[i].webkitGetAsEntry();
        if (entry) topEntries.push(entry);
      }
      for (const entry of topEntries) {
        await _walkWebkitEntry(entry, "", out);
      }
      if (out.length > 0) return out;
    }
    const files = dataTransfer.files || [];
    for (let i = 0; i < files.length; i += 1) {
      const f = files[i];
      if (!f || shouldIgnoreDroppedFilename(f.name)) continue;
      out.push({ file: f, relativeFolder: "" });
    }
    return out;
  }

  function extractInputFiles(fileList) {
    const out = [];
    if (!fileList) return out;
    for (let i = 0; i < fileList.length; i += 1) {
      const file = fileList[i];
      if (!file || shouldIgnoreDroppedFilename(file.name)) continue;
      let relativeFolder = "";
      const relPath = String(file.webkitRelativePath || "").replace(/\\/g, "/");
      if (relPath.includes("/")) {
        const parts = relPath.split("/");
        parts.pop();
        relativeFolder = parts.join("/");
      }
      out.push({ file, relativeFolder });
    }
    return out;
  }

  function resolveMaxParallelUploads(userSettings) {
    const raw = Number(userSettings && userSettings.upload_max_concurrent);
    const allowed = C.MEDIA_UPLOAD.ALLOWED_CONCURRENCY || [1, 2, 4, 6, 7, 8];
    if (Number.isFinite(raw) && allowed.includes(raw)) {
      return raw;
    }
    return C.MEDIA_UPLOAD.DEFAULT_MAX_CONCURRENT;
  }

  function resolveUploadChunkSizeBytes(userSettings) {
    const rawMb = Number(userSettings && userSettings.upload_chunk_size_mb);
    const allowedMb = C.MEDIA_UPLOAD.ALLOWED_CHUNK_SIZE_MB || [8, 16, 32];
    if (Number.isFinite(rawMb) && allowedMb.includes(rawMb)) {
      return Math.min(
        C.MEDIA_UPLOAD.MAX_CHUNK_SIZE_BYTES,
        rawMb * C.MEDIA_UPLOAD.BYTES_PER_MIB
      );
    }
    return C.MEDIA_UPLOAD.CHUNK_SIZE_BYTES;
  }

  function isPlainHttpOrigin() {
    return (
      typeof global !== "undefined" &&
      global.location &&
      global.location.protocol === "http:"
    );
  }

  function computeUploadProgressSummary(items) {
    const list = Array.isArray(items) ? items : [];
    let totalCount = 0;
    let activeCount = 0;
    let queuedCount = 0;
    let pausedCount = 0;
    let doneCount = 0;
    let failedCount = 0;
    let skippedCount = 0;
    let totalBytes = 0;
    let uploadedBytes = 0;
    let speedBps = 0;

    for (const it of list) {
      if (!it || it.status === "cancelled") continue;
      totalCount += 1;
      const sz = Math.max(0, Number(it.totalSize || 0));
      const up = Math.min(sz, Math.max(0, Number(it.bytesUploaded || 0)));
      if (it.status !== "skipped" && it.status !== "error") {
        totalBytes += sz;
        uploadedBytes += it.status === "done" ? sz : up;
      }
      if (
        it.status === "uploading" ||
        it.status === "finalizing" ||
        it.status === "retrying"
      ) {
        activeCount += 1;
        speedBps += Math.max(0, Number(it.speedBps || 0));
      } else if (it.status === "queued") {
        queuedCount += 1;
      } else if (it.status === "paused" || it.status === "paused_offline") {
        pausedCount += 1;
      } else if (it.status === "done") {
        doneCount += 1;
      } else if (it.status === "error") {
        failedCount += 1;
      } else if (it.status === "skipped") {
        skippedCount += 1;
      }
    }

    const percent =
      totalBytes > 0
        ? Math.min(100, Math.round((uploadedBytes / totalBytes) * 100))
        : doneCount > 0 && activeCount === 0 && queuedCount === 0
          ? 100
          : 0;
    const remainingBytes = Math.max(0, totalBytes - uploadedBytes);
    const etaSec = speedBps > 0 ? Math.ceil(remainingBytes / speedBps) : null;

    return {
      totalCount,
      activeCount,
      queuedCount,
      pausedCount,
      doneCount,
      failedCount,
      skippedCount,
      totalBytes,
      uploadedBytes,
      percent,
      speedBps,
      etaSec,
    };
  }

  function formatEtaCompact(seconds) {
    const s = Number(seconds);
    if (!Number.isFinite(s) || s <= 0) return "";
    if (s < 60) return `${Math.ceil(s)}s`;
    const mins = Math.floor(s / 60);
    const remS = Math.floor(s % 60);
    if (mins < 60) return remS > 0 ? `${mins}m ${remS}s` : `${mins}m`;
    const hrs = Math.floor(mins / 60);
    const remM = mins % 60;
    return `${hrs}h ${String(remM).padStart(2, "0")}m`;
  }

  function loadConflictPolicyPreference() {
    const allowed = Object.values(C.MEDIA_UPLOAD.CONFLICT_POLICIES);
    try {
      const saved = global.localStorage
        ? global.localStorage.getItem(C.MEDIA_UPLOAD.CONFLICT_STORAGE_KEY)
        : null;
      if (saved && allowed.includes(saved)) return saved;
    } catch (_err) {
      // Ignore storage access errors in private browsing
    }
    return C.MEDIA_UPLOAD.CONFLICT_POLICIES.AUTO_RENAME;
  }

  function saveConflictPolicyPreference(policy) {
    const allowed = Object.values(C.MEDIA_UPLOAD.CONFLICT_POLICIES);
    if (!allowed.includes(policy)) return;
    try {
      if (global.localStorage) {
        global.localStorage.setItem(C.MEDIA_UPLOAD.CONFLICT_STORAGE_KEY, policy);
      }
    } catch (_err) {
      // Ignore storage access errors
    }
  }

  function sleepMs(ms) {
    return new Promise((resolve) => setTimeout(resolve, ms));
  }

  function isTransientUploadError(err) {
    if (!err) return false;
    if (err.transient) return true;
    return TRANSIENT_HTTP_STATUSES.has(Number(err.status));
  }

  function partitionRemoteUploadSessions(sessions) {
    const list = Array.isArray(sessions) ? sessions : [];
    const activeRemote = [];
    const interrupted = [];
    for (const s of list) {
      if (!s || !s.session_id) continue;
      if (s.is_active === true) {
        activeRemote.push(s);
      } else {
        interrupted.push(s);
      }
    }
    return { activeRemote, interrupted };
  }

  function computeRemoteActiveSummary(activeRemoteSessions) {
    const list = Array.isArray(activeRemoteSessions) ? activeRemoteSessions : [];
    let totalBytes = 0;
    let uploadedBytes = 0;
    for (const s of list) {
      if (!s) continue;
      const sz = Math.max(0, Number(s.total_size || 0));
      const up = Math.min(sz, Math.max(0, Number(s.bytes_received || 0)));
      totalBytes += sz;
      uploadedBytes += up;
    }
    const percent =
      totalBytes > 0 ? Math.min(99, Math.round((uploadedBytes / totalBytes) * 100)) : 0;
    return {
      count: list.length,
      totalBytes,
      uploadedBytes,
      percent,
    };
  }

  function createMethods() {
    return {
      hasActiveMediaUploads() {
        const items = (this.uploadState && this.uploadState.items) || [];
        return items.some(
          (it) =>
            it &&
            (it.status === "uploading" ||
              it.status === "finalizing" ||
              it.status === "retrying" ||
              it.status === "queued")
        );
      },

      remoteActiveUploads() {
        return partitionRemoteUploadSessions(
          (this.uploadState && this.uploadState.pendingSessions) || []
        ).activeRemote;
      },

      interruptedUploads() {
        return partitionRemoteUploadSessions(
          (this.uploadState && this.uploadState.pendingSessions) || []
        ).interrupted;
      },

      hasRemoteActiveUploads() {
        return this.remoteActiveUploads().length > 0;
      },

      hasInterruptedUploads() {
        return this.interruptedUploads().length > 0;
      },

      remoteActiveUploadSummary() {
        return computeRemoteActiveSummary(this.remoteActiveUploads());
      },

      showUploadActivityWidget() {
        const st = this.uploadState;
        if (!st) return false;
        const activeOrVisible = (st.items || []).some((it) => it && it.status !== "cancelled");
        const hasPending = Array.isArray(st.pendingSessions) && st.pendingSessions.length > 0;
        return activeOrVisible || hasPending;
      },

      uploadSummary() {
        return computeUploadProgressSummary(
          (this.uploadState && this.uploadState.items) || []
        );
      },

      uploadAutomationRuleForFolder(folderPath) {
        if (typeof this.inboxRuleForFolder !== "function") return null;
        const matched = this.inboxRuleForFolder(folderPath || this.currentDir || "/");
        if (!matched || !matched.rule || !matched.rule.enabled) return null;
        return matched.rule;
      },

      formatUploadSpeed(bps) {
        const Fmt = global.MKVForgeFormatters;
        const n = Number(bps || 0);
        if (!Fmt || n <= 0) return "";
        return `${Fmt.formatBytes(n)}/s`;
      },

      formatUploadEta(sec) {
        return formatEtaCompact(sec);
      },

      openUploadDrawer(targetFolder = null) {
        if (targetFolder) {
          this.uploadState.targetFolder = targetFolder;
        } else if (this.isDirView && this.currentDir) {
          this.uploadState.targetFolder = this.currentDir;
        }
        this.uploadDrawerOpen = true;
        this._syncBodyScrollLock(this.hasActiveModalOverlay);
        this._scheduleMobileNavSync();
        this.loadPendingMediaUploads();
        this._syncRemoteUploadPolling();
      },

      closeUploadDrawer() {
        if (!this.uploadDrawerOpen) return;
        this.uploadDrawerOpen = false;
        this._syncBodyScrollLock(this.hasActiveModalOverlay);
        this._scheduleMobileNavSync();
        this._syncRemoteUploadPolling();
      },

      isPlainHttpUploadWarningVisible() {
        const limit = resolveMaxParallelUploads(this.userSettings);
        return (
          isPlainHttpOrigin() &&
          limit >= C.MEDIA_UPLOAD.PLAIN_HTTP_SOCKET_WARN_THRESHOLD
        );
      },

      setUploadConflictPolicy(policy) {
        const allowed = Object.values(C.MEDIA_UPLOAD.CONFLICT_POLICIES);
        if (!allowed.includes(policy)) return;
        this.uploadState.conflictPolicy = policy;
        saveConflictPolicyPreference(policy);
        if (
          this.userSettings &&
          this.userSettings.upload_conflict_policy !== policy &&
          typeof this.updateUserSettings === "function"
        ) {
          this.updateUserSettings({ upload_conflict_policy: policy });
        }
        for (const it of this.uploadState.items || []) {
          if (it.status === "queued" && !it.sessionId) {
            it.conflictPolicy = policy;
          }
        }
      },

      openUploadFilePicker(
        targetFolder = null,
        { resumeSession = null, folderMode = false } = {}
      ) {
        if (targetFolder === null && !this.isDirView && !resumeSession) {
          // In "All Files" view, let user choose a destination folder first
          this.openFolderPicker({
            purpose: "upload_dest",
            initialPath: this.uploadState.targetFolder || "/",
            title: "Choose Upload Destination",
          });
          return;
        }

        const resolvedFolder =
          (resumeSession && resumeSession.folder_path) ||
          targetFolder ||
          (this.isDirView ? this.currentDir : this.uploadState.targetFolder) ||
          "/";
        this.uploadState.targetFolder = resolvedFolder;
        this.uploadState.pendingResumeTarget = resumeSession || null;

        const inputId = folderMode ? "library-upload-folder-input" : "library-upload-file-input";
        const input = typeof document !== "undefined" ? document.getElementById(inputId) : null;
        if (!input) return;
        input.value = "";
        input.click();
      },

      onUploadInputChange(event) {
        const input = event && event.target;
        const files = input && input.files;
        if (!files || files.length === 0) {
          this.uploadState.pendingResumeTarget = null;
          return;
        }
        const entries = extractInputFiles(files);
        const resumeTarget = this.uploadState.pendingResumeTarget || null;
        this.uploadState.pendingResumeTarget = null;
        if (input) input.value = "";
        if (entries.length === 0) {
          this.showToast("No eligible files selected.", "info");
          return;
        }
        const targetFolder =
          (resumeTarget && resumeTarget.folder_path) ||
          this.uploadState.targetFolder ||
          this.currentDir ||
          "/";
        this.enqueueMediaUploads(entries, targetFolder, { resumeTarget });
      },

      onLibraryDragEnter(event) {
        if (!this.isDirView || this.route !== C.ROUTES.LIBRARY) return;
        const types = event.dataTransfer && event.dataTransfer.types;
        if (!types || !Array.from(types).includes("Files")) return;
        event.preventDefault();
        this._uploadDragDepth = (this._uploadDragDepth || 0) + 1;
        this.uploadDragActive = true;
      },

      onLibraryDragOver(event) {
        if (!this.isDirView || this.route !== C.ROUTES.LIBRARY) return;
        const types = event.dataTransfer && event.dataTransfer.types;
        if (!types || !Array.from(types).includes("Files")) return;
        event.preventDefault();
        if (event.dataTransfer) {
          event.dataTransfer.dropEffect = "copy";
        }
      },

      onLibraryDragLeave(event) {
        if (!this.uploadDragActive) return;
        event.preventDefault();
        this._uploadDragDepth = Math.max(0, (this._uploadDragDepth || 1) - 1);
        if (this._uploadDragDepth === 0) {
          this.uploadDragActive = false;
          this.uploadDropFolder = null;
        }
      },

      async onLibraryDrop(event, overrideFolder = null) {
        event.preventDefault();
        const targetFolder = overrideFolder || this.uploadDropFolder || this.currentDir || "/";
        this._uploadDragDepth = 0;
        this.uploadDragActive = false;
        this.uploadDropFolder = null;
        if (this.route !== C.ROUTES.LIBRARY) return;
        const entries = await extractDroppedEntries(event.dataTransfer);
        if (entries.length === 0) {
          this.showToast("No uploadable files found in drop.", "info");
          return;
        }
        this.enqueueMediaUploads(entries, targetFolder);
      },

      onFolderTileDragEnter(event, folderPath) {
        if (!this.uploadDragActive || !folderPath) return;
        event.preventDefault();
        event.stopPropagation();
        this.uploadDropFolder = folderPath;
      },

      onFolderTileDragOver(event, folderPath) {
        if (!folderPath) return;
        const types = event.dataTransfer && event.dataTransfer.types;
        if (!types || !Array.from(types).includes("Files")) return;
        event.preventDefault();
        event.stopPropagation();
        if (event.dataTransfer) event.dataTransfer.dropEffect = "copy";
        this.uploadDragActive = true;
        this.uploadDropFolder = folderPath;
      },

      onFolderTileDragLeave(event, folderPath) {
        if (this.uploadDropFolder !== folderPath) return;
        const related = event.relatedTarget;
        if (related && event.currentTarget && event.currentTarget.contains(related)) {
          return;
        }
        this.uploadDropFolder = null;
      },

      async onFolderTileDrop(event, folderPath) {
        event.stopPropagation();
        await this.onLibraryDrop(event, folderPath);
      },

      enqueueMediaUploads(
        entries,
        baseFolder = "/",
        { conflictPolicyOverride = null, resumeTarget = null } = {}
      ) {
        const list = Array.isArray(entries) ? entries : [];
        if (list.length === 0) return 0;

        const policy =
          conflictPolicyOverride ||
          (this.uploadState && this.uploadState.conflictPolicy) ||
          C.MEDIA_UPLOAD.CONFLICT_POLICIES.AUTO_RENAME;

        let matchedResume = false;
        const newItems = [];
        for (const entry of list) {
          if (!entry || !entry.file) continue;
          const file = entry.file;
          const folderPath = joinUploadFolder(baseFolder, entry.relativeFolder || "");
          const fileMtime = Math.max(0, Math.round(Number(file.lastModified || 0)));
          const totalSize = Math.max(0, Number(file.size || 0));

          if (
            resumeTarget &&
            resumeTarget.filename === file.name &&
            Number(resumeTarget.total_size) === totalSize &&
            Number(resumeTarget.file_mtime) === fileMtime
          ) {
            matchedResume = true;
          }

          newItems.push({
            localId: `up-${_localIdSeq++}`,
            file,
            filename: file.name,
            folderPath,
            totalSize,
            fileMtime,
            bytesUploaded: 0,
            percent: 0,
            speedBps: 0,
            status: "queued",
            error: null,
            conflictPolicy: policy,
            sessionId: null,
            resumed: false,
            renamedTo: null,
            isMedia: false,
            retries: 0,
            _xhr: null,
          });
        }

        if (resumeTarget && !matchedResume && newItems.length > 0) {
          const pct =
            resumeTarget.total_size > 0
              ? Math.round((resumeTarget.bytes_received / resumeTarget.total_size) * 100)
              : 0;
          this.showToast(
            `Selected '${newItems[0].filename}' (started as new upload) — '${resumeTarget.filename}' is still paused at ${pct}%.`,
            "info"
          );
        }

        this.uploadState.items = [...newItems, ...(this.uploadState.items || [])];
        this.uploadState.targetFolder = baseFolder;
        const shouldAutoOpen =
          !this.userSettings || this.userSettings.upload_auto_open_drawer !== false;
        if (shouldAutoOpen) {
          this.uploadDrawerOpen = true;
          this._syncBodyScrollLock(this.hasActiveModalOverlay);
          this._scheduleMobileNavSync();
        }
        this._pumpUploadQueue();
        return newItems.length;
      },

      _syncRemoteUploadPolling() {
        const isHidden =
          typeof document !== "undefined" && document.visibilityState === "hidden";
        const shouldPoll =
          !this.isLoginRequired &&
          !isHidden &&
          (this.hasRemoteActiveUploads() ||
            (this.uploadDrawerOpen && this.hasInterruptedUploads()));

        if (shouldPoll && !this._remoteUploadPollTimer) {
          this._remoteUploadPollTimer = setInterval(() => {
            if (
              typeof document !== "undefined" &&
              document.visibilityState === "hidden"
            ) {
              this._stopRemoteUploadPolling();
              return;
            }
            this.loadPendingMediaUploads();
          }, C.TIMINGS_MS.MEDIA_UPLOAD_REMOTE_POLL_MS);
        } else if (!shouldPoll && this._remoteUploadPollTimer) {
          this._stopRemoteUploadPolling();
        }
      },

      _stopRemoteUploadPolling() {
        if (this._remoteUploadPollTimer) {
          clearInterval(this._remoteUploadPollTimer);
          this._remoteUploadPollTimer = null;
        }
      },

      async loadPendingMediaUploads() {
        if (this.isLoginRequired || this._remoteUploadPollInFlight) return;
        this._remoteUploadPollInFlight = true;
        try {
          const res = await Api.getPendingMediaUploads();
          const sessions = Array.isArray(res && res.sessions) ? res.sessions : [];
          // Hide sessions already tracked in active local items
          const activeSessionIds = new Set(
            (this.uploadState.items || [])
              .filter((it) => it && it.sessionId && it.status !== "cancelled")
              .map((it) => it.sessionId)
          );
          this.uploadState.pendingSessions = sessions.filter(
            (s) => s && !activeSessionIds.has(s.session_id)
          );
        } catch (_err) {
          // Silent on background check
        } finally {
          this._remoteUploadPollInFlight = false;
          this._syncRemoteUploadPolling();
        }
      },

      async discardPendingMediaUpload(sessionId) {
        if (!sessionId) return;
        const found = (this.uploadState.pendingSessions || []).find(
          (s) => s.session_id === sessionId
        );
        if (found && found.is_active === true) {
          this.showToast(
            "Cannot discard an upload that is actively transferring on another device.",
            "info"
          );
          return;
        }
        try {
          await Api.cancelMediaUpload(sessionId);
          this.uploadState.pendingSessions = (this.uploadState.pendingSessions || []).filter(
            (s) => s.session_id !== sessionId
          );
          const Fmt = global.MKVForgeFormatters;
          const freed =
            found && found.bytes_received > 0 && Fmt
              ? ` (freed ${Fmt.formatBytes(found.bytes_received)})`
              : "";
          this.showToast(`Discarded interrupted upload${freed}.`, "info");
        } catch (err) {
          this.showToast(err.message || "Failed to discard interrupted upload.", "error");
        }
      },

      pauseUploadItem(localId) {
        const item = (this.uploadState.items || []).find((it) => it.localId === localId);
        if (!item) return;
        if (
          item.status !== "uploading" &&
          item.status !== "queued" &&
          item.status !== "retrying"
        ) {
          return;
        }
        item.status = "paused";
        item.speedBps = 0;
        if (item._xhr) {
          try {
            item._xhr.abort();
          } catch (_err) {
            // Ignore abort errors
          }
          item._xhr = null;
        }
        this._syncUploadWakeLock();
        this._pumpUploadQueue();
      },

      resumeUploadItem(localId) {
        const item = (this.uploadState.items || []).find((it) => it.localId === localId);
        if (!item) return;
        if (item.status !== "paused" && item.status !== "paused_offline") return;
        item.status = "queued";
        item.error = null;
        this._pumpUploadQueue();
      },

      retryUploadItem(localId, { conflictPolicy = null } = {}) {
        const item = (this.uploadState.items || []).find((it) => it.localId === localId);
        if (!item) return;
        if (conflictPolicy) {
          item.conflictPolicy = conflictPolicy;
          // If changing policy on a skipped/failed item without session, start fresh init
          if (item.status === "skipped" || item.status === "error") {
            item.sessionId = null;
            item.bytesUploaded = 0;
            item.percent = 0;
          }
        }
        item.status = "queued";
        item.error = null;
        item.retries = 0;
        this._pumpUploadQueue();
      },

      async cancelUploadItem(localId) {
        const item = (this.uploadState.items || []).find((it) => it.localId === localId);
        if (!item) return;
        const sid = item.sessionId;
        item.status = "cancelled";
        item.speedBps = 0;
        if (item._xhr) {
          try {
            item._xhr.abort();
          } catch (_err) {
            // Ignore abort errors
          }
          item._xhr = null;
        }
        if (sid) {
          try {
            await Api.cancelMediaUpload(sid);
          } catch (_err) {
            // Best-effort cleanup
          }
        }
        this.uploadState.items = (this.uploadState.items || []).filter(
          (it) => it.localId !== localId
        );
        this._syncUploadWakeLock();
        this._pumpUploadQueue();
      },

      clearFinishedUploads() {
        this.uploadState.items = (this.uploadState.items || []).filter(
          (it) =>
            it &&
            it.status !== "done" &&
            it.status !== "skipped" &&
            it.status !== "cancelled"
        );
      },

      handleUploadNetworkOffline() {
        let pausedAny = false;
        for (const item of this.uploadState.items || []) {
          if (item.status === "uploading" || item.status === "retrying") {
            item.status = "paused_offline";
            item.speedBps = 0;
            if (item._xhr) {
              try {
                item._xhr.abort();
              } catch (_err) {}
              item._xhr = null;
            }
            pausedAny = true;
          }
        }
        if (pausedAny) {
          this.showToast("Connection lost — uploads paused and will resume automatically.", "info");
        }
        this._syncUploadWakeLock();
      },

      handleUploadNetworkOnline() {
        let resumedAny = false;
        for (const item of this.uploadState.items || []) {
          if (item.status === "paused_offline") {
            item.status = "queued";
            item.error = null;
            resumedAny = true;
          }
        }
        if (resumedAny) {
          this.showToast("Back online — resuming paused uploads.", "info");
          this._pumpUploadQueue();
        }
      },

      handleUploadAuthExpired() {
        for (const item of this.uploadState.items || []) {
          if (
            item.status === "uploading" ||
            item.status === "retrying" ||
            item.status === "queued"
          ) {
            item.status = "paused";
            item.speedBps = 0;
            item.error = "Session expired — sign in to resume";
            if (item._xhr) {
              try {
                item._xhr.abort();
              } catch (_err) {}
              item._xhr = null;
            }
          }
        }
        this._syncUploadWakeLock();
      },

      async _syncUploadWakeLock() {
        const nav = typeof navigator !== "undefined" ? navigator : null;
        if (!nav || !nav.wakeLock || typeof nav.wakeLock.request !== "function") {
          return;
        }
        const wakeEnabled =
          !this.userSettings || this.userSettings.upload_keep_screen_awake !== false;
        const needLock = wakeEnabled && this.hasActiveMediaUploads();
        if (needLock && !this._uploadWakeLock) {
          try {
            this._uploadWakeLock = await nav.wakeLock.request("screen");
          } catch (_err) {
            this._uploadWakeLock = null;
          }
        } else if (!needLock && this._uploadWakeLock) {
          try {
            await this._uploadWakeLock.release();
          } catch (_err) {
            // Ignore release errors
          }
          this._uploadWakeLock = null;
        }
      },

      _pumpUploadQueue() {
        const items = this.uploadState.items || [];
        const maxParallel = resolveMaxParallelUploads(this.userSettings);
        const runningCount = items.filter(
          (it) =>
            it &&
            (it.status === "uploading" ||
              it.status === "finalizing" ||
              it.status === "retrying")
        ).length;

        const slots = Math.max(0, maxParallel - runningCount);
        if (slots <= 0) {
          this._syncUploadWakeLock();
          return;
        }

        const nextCandidates = items
          .filter((it) => it && it.status === "queued")
          .slice(0, slots);

        for (const item of nextCandidates) {
          this._runSingleUploadItem(item);
        }
        this._syncUploadWakeLock();
      },

      async _callWithTransientRetry(item, fn) {
        let attempt = 0;
        while (true) {
          if (item.status !== "uploading" && item.status !== "retrying" && item.status !== "finalizing") {
            const abortErr = new Error("Upload paused or cancelled.");
            abortErr.aborted = true;
            throw abortErr;
          }
          try {
            return await fn();
          } catch (err) {
            if (err && Number(err.status) === 401) {
              this.handleUploadAuthExpired();
              const authErr = new Error("Session expired");
              authErr.aborted = true;
              throw authErr;
            }
            if (typeof navigator !== "undefined" && navigator.onLine === false) {
              item.status = "paused_offline";
              item.speedBps = 0;
              this._syncUploadWakeLock();
              const offErr = new Error("Offline");
              offErr.aborted = true;
              throw offErr;
            }
            if (isTransientUploadError(err) && attempt < RETRY_BACKOFF_MS.length) {
              const prevStatus = item.status;
              const delay = RETRY_BACKOFF_MS[attempt];
              attempt += 1;
              item.status = "retrying";
              item.speedBps = 0;
              await sleepMs(delay);
              if (item.status !== "retrying") {
                const cancelErr = new Error("Upload paused or cancelled.");
                cancelErr.aborted = true;
                throw cancelErr;
              }
              item.status = prevStatus;
              continue;
            }
            throw err;
          }
        }
      },

      async _runSingleUploadItem(item) {
        if (!item || item.status !== "queued") return;
        item.status = "uploading";
        item.error = null;
        const configuredChunkSize = resolveUploadChunkSizeBytes(this.userSettings);
        let chunkSize = configuredChunkSize;

        try {
          // 1. Resume existing session (falling back transparently to fresh init if expired/404)
          if (item.sessionId) {
            try {
              const st = await this._callWithTransientRetry(item, () =>
                Api.getMediaUploadStatus(item.sessionId)
              );
              if (item.status !== "uploading") return;
              item.bytesUploaded = Number(st.bytes_received || 0);
              chunkSize = Math.min(
                C.MEDIA_UPLOAD.MAX_CHUNK_SIZE_BYTES,
                configuredChunkSize || Number(st.chunk_size || C.MEDIA_UPLOAD.CHUNK_SIZE_BYTES)
              );
            } catch (statusErr) {
              if (statusErr && statusErr.aborted) return;
              if (statusErr && Number(statusErr.status) === 404) {
                // Server session expired (>24h GC) -> seamlessly restart from byte 0
                item.sessionId = null;
                item.bytesUploaded = 0;
                item.percent = 0;
                item.resumed = false;
              } else {
                throw statusErr;
              }
            }
          }

          if (!item.sessionId) {
            const initRes = await this._callWithTransientRetry(item, () =>
              Api.initMediaUpload({
                folder_path: item.folderPath,
                filename: item.filename,
                total_size: item.totalSize,
                file_mtime: item.fileMtime,
                conflict_policy: item.conflictPolicy,
              })
            );
            if (item.status !== "uploading") return;

            if (initRes.already_exists) {
              item.status = "skipped";
              item.error = "File already exists in destination folder";
              item.speedBps = 0;
              this._pumpUploadQueue();
              return;
            }
            item.sessionId = initRes.session_id;
            item.bytesUploaded = Number(initRes.bytes_received || 0);
            item.resumed = Boolean(initRes.resumed);
            chunkSize = Math.min(
              C.MEDIA_UPLOAD.MAX_CHUNK_SIZE_BYTES,
              configuredChunkSize || Number(initRes.chunk_size || C.MEDIA_UPLOAD.CHUNK_SIZE_BYTES)
            );
            item.percent =
              item.totalSize > 0
                ? Math.min(99, Math.round((item.bytesUploaded / item.totalSize) * 100))
                : 100;
            // Remove matched session from pending Interrupted Uploads list
            this.uploadState.pendingSessions = (
              this.uploadState.pendingSessions || []
            ).filter((s) => s.session_id !== item.sessionId);
          }

          // 2. Stream sequential Blob slices directly (zero JS ArrayBuffer RAM copy)
          let consecutiveOffsetResyncs = 0;
          const maxOffsetResyncs = C.MEDIA_UPLOAD.MAX_CONSECUTIVE_OFFSET_RESYNCS;
          while (item.bytesUploaded < item.totalSize) {
            if (item.status !== "uploading" && item.status !== "retrying") {
              return;
            }
            const offset = item.bytesUploaded;
            const end = Math.min(item.totalSize, offset + chunkSize);
            const slice = item.file.slice(offset, end);
            const chunkStartedAt = Date.now();
            let lastLoaded = 0;
            let lastTick = chunkStartedAt;

            try {
              const chunkRes = await Api.uploadMediaChunk(
                item.sessionId,
                offset,
                slice,
                {
                  onXhr: (xhr) => {
                    item._xhr = xhr;
                  },
                  onProgress: (loaded) => {
                    if (item.status !== "uploading") return;
                    const currentTotal = Math.min(item.totalSize, offset + loaded);
                    item.bytesUploaded = currentTotal;
                    item.percent =
                      item.totalSize > 0
                        ? Math.min(99, Math.round((currentTotal / item.totalSize) * 100))
                        : 99;
                    const now = Date.now();
                    const dtSec = (now - lastTick) / 1000;
                    if (dtSec >= MIN_ELAPSED_SEC_FOR_SPEED) {
                      const instSpeed = Math.max(0, (loaded - lastLoaded) / dtSec);
                      item.speedBps =
                        item.speedBps > 0
                          ? item.speedBps * (1 - SPEED_EMA_ALPHA) + instSpeed * SPEED_EMA_ALPHA
                          : instSpeed;
                      lastLoaded = loaded;
                      lastTick = now;
                    }
                  },
                }
              );
              item._xhr = null;
              const committedBytes = Number(chunkRes.bytes_received || end);
              const chunkElapsedSec = Math.max(
                MIN_ELAPSED_SEC_FOR_SPEED,
                (Date.now() - chunkStartedAt) / 1000
              );
              const chunkSentBytes = Math.max(0, committedBytes - offset);
              if (chunkSentBytes > 0 && lastLoaded === 0) {
                const instSpeed = chunkSentBytes / chunkElapsedSec;
                item.speedBps =
                  item.speedBps > 0
                    ? item.speedBps * (1 - SPEED_EMA_ALPHA) + instSpeed * SPEED_EMA_ALPHA
                    : instSpeed;
              }
              item.bytesUploaded = committedBytes;
              item.percent =
                item.totalSize > 0
                  ? Math.min(99, Math.round((item.bytesUploaded / item.totalSize) * 100))
                  : 99;
              item.retries = 0;
              consecutiveOffsetResyncs = 0;
              item.status = "uploading";
            } catch (err) {
              item._xhr = null;
              if (err && err.aborted) {
                return;
              }
              if (err && Number(err.status) === 401) {
                this.handleUploadAuthExpired();
                return;
              }
              // Bounded offset mismatch (409 with expected_offset) -> resync safely
              if (
                err &&
                Number(err.status) === 409 &&
                err.payload &&
                Number.isFinite(Number(err.payload.expected_offset))
              ) {
                consecutiveOffsetResyncs += 1;
                if (consecutiveOffsetResyncs > maxOffsetResyncs) {
                  throw new Error("Upload offset repeatedly drifted out of sync with server.");
                }
                item.bytesUploaded = Number(err.payload.expected_offset);
                continue;
              }
              // Offline detection -> pause cleanly and auto-resume when online
              if (
                typeof navigator !== "undefined" &&
                navigator.onLine === false
              ) {
                item.status = "paused_offline";
                item.speedBps = 0;
                this._syncUploadWakeLock();
                return;
              }
              // Transient error -> exponential backoff + server status offset resync
              if (isTransientUploadError(err) && item.retries < RETRY_BACKOFF_MS.length) {
                const delay = RETRY_BACKOFF_MS[item.retries];
                item.retries += 1;
                item.status = "retrying";
                item.speedBps = 0;
                await sleepMs(delay);
                if (item.status !== "retrying") return;
                try {
                  const statusRes = await Api.getMediaUploadStatus(item.sessionId);
                  item.bytesUploaded = Number(statusRes.bytes_received || 0);
                } catch (_resyncErr) {
                  // Will retry on next iteration
                }
                item.status = "uploading";
                continue;
              }
              throw err;
            }
          }

          // 3. Finalize atomically (with transient retry protection)
          if (item.status !== "uploading") return;
          item.status = "finalizing";
          item.speedBps = 0;
          item.percent = 100;
          const completed = await this._callWithTransientRetry(item, () =>
            Api.completeMediaUpload(item.sessionId)
          );
          if (item.status !== "finalizing") return;
          item.status = "done";
          item.isMedia = Boolean(completed && completed.is_media);
          item.renamedTo =
            completed && completed.renamed ? completed.filename : null;

          // Refresh Library if viewing the target folder
          if (
            this.route === C.ROUTES.LIBRARY &&
            typeof this.loadLibrary === "function"
          ) {
            this.loadLibrary({ clearStale: false, preserveSelection: true });
          }
        } catch (err) {
          item._xhr = null;
          if (err && Number(err.status) === 401) {
            this.handleUploadAuthExpired();
            return;
          }
          if (item.status === "paused" || item.status === "cancelled") {
            return;
          }
          item.status = "error";
          item.speedBps = 0;
          item.error = (err && err.message) || "Upload failed";
        } finally {
          this._syncUploadWakeLock();
          this._pumpUploadQueue();
        }
      },
    };
  }

  global.MKVForgeUploadController = Object.freeze({
    shouldIgnoreDroppedFilename,
    joinUploadFolder,
    extractDroppedEntries,
    extractInputFiles,
    resolveMaxParallelUploads,
    resolveUploadChunkSizeBytes,
    partitionRemoteUploadSessions,
    computeRemoteActiveSummary,
    computeUploadProgressSummary,
    formatEtaCompact,
    loadConflictPolicyPreference,
    saveConflictPolicyPreference,
    createMethods,
  });
})(window);
