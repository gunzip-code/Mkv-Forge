/* Controller mixin for Visual MKV Split / Trim and Join / Append sheets. */

(function attachSplitJoinController(global) {
  const C = global.MKVForgeConstants;
  const Api = global.MKVForgeApi;
  const Ed = global.MKVForgeEditor;
  const Ch = global.MKVForgeChapters;
  const SJ = global.MKVForgeSplitJoin;

  const HTTP_NO_CONTENT = 204;
  const HTTP_SERVER_ERROR_MIN = 500;
  const FRAME_FETCH_MAX_ATTEMPTS = 2;
  const FRAME_RETRY_DELAY_MS = 120;
  const SCISSOR_DOUBLE_TAP_MS = 320;
  const DRAFT_PEEK_CENTER_INDEX = 1;
  const DRAFT_PEEK_FETCH_ORDER = [1, 0, 2];

  function createMethods() {
    const rt = {
      splitPreviewTimer: null,
      splitPreviewSeq: 0,
      joinPreviewTimer: null,
      joinPreviewSeq: 0,
      peekRunSeq: 0,
      scanRunSeq: 0,
      lastScissorTapCutMs: null,
      lastScissorTapAt: 0,
      activeControllers: new Set(),
      objectUrls: new Set(),
    };

    function _abortFrames() {
      rt.activeControllers.forEach((ctrl) => {
        try {
          ctrl.abort();
        } catch (_err) {
          // Ignore
        }
      });
      rt.activeControllers.clear();
    }

    function _revokeUrl(url) {
      if (!url) return;
      rt.objectUrls.delete(url);
      if (global.URL && typeof global.URL.revokeObjectURL === "function") {
        try {
          global.URL.revokeObjectURL(url);
        } catch (_err) {
          // Ignore
        }
      }
    }

    function _revokeAllUrls() {
      Array.from(rt.objectUrls).forEach(_revokeUrl);
      rt.objectUrls.clear();
    }

    function _clearSplitTimer() {
      if (rt.splitPreviewTimer !== null) {
        clearTimeout(rt.splitPreviewTimer);
        rt.splitPreviewTimer = null;
      }
    }

    function _clearJoinTimer() {
      if (rt.joinPreviewTimer !== null) {
        clearTimeout(rt.joinPreviewTimer);
        rt.joinPreviewTimer = null;
      }
    }

    return {
      async _fetchSplitFrameObjectUrl(tsMs, mode, signal) {
        const modal = this.splitModal;
        if (!modal || !modal.hasVideo) {
          return { url: null, conflict: null, aborted: false };
        }
        const clamped = Ch.clampFrameTimestampMs(tsMs, modal.durationMs);
        const url = Api.buildSceneFrameUrl(
          modal.fileId,
          clamped,
          mode || C.SCENE_PICKER.MODE_FAST,
          modal.videoFingerprint
        );
        for (let attempt = 1; attempt <= FRAME_FETCH_MAX_ATTEMPTS; attempt += 1) {
          if (signal && signal.aborted) {
            return { url: null, conflict: null, aborted: true };
          }
          try {
            const resp = await fetch(url, {
              credentials: "same-origin",
              signal,
              cache: "default",
            });
            if (signal && signal.aborted) {
              return { url: null, conflict: null, aborted: true };
            }
            if (resp.status === C.UNITS.HTTP_CONFLICT) {
              let detail = "File is busy with an active job — scene previews are paused.";
              try {
                const payload = await resp.json();
                if (payload && typeof payload.detail === "string") {
                  detail = payload.detail;
                }
              } catch (_err) {
                // Keep fallback message
              }
              return { url: null, conflict: detail, aborted: false };
            }
            if (resp.status === HTTP_NO_CONTENT || !resp.ok) {
              const retryable =
                resp.status === HTTP_NO_CONTENT || resp.status >= HTTP_SERVER_ERROR_MIN;
              if (retryable && attempt < FRAME_FETCH_MAX_ATTEMPTS) {
                await new Promise((resolve) => setTimeout(resolve, FRAME_RETRY_DELAY_MS));
                continue;
              }
              return { url: null, conflict: null, aborted: false };
            }
            const blob = await resp.blob();
            if (signal && signal.aborted) {
              return { url: null, conflict: null, aborted: true };
            }
            const objUrl = global.URL.createObjectURL(blob);
            rt.objectUrls.add(objUrl);
            return { url: objUrl, conflict: null, aborted: false };
          } catch (err) {
            if ((err && err.name === "AbortError") || (signal && signal.aborted)) {
              return { url: null, conflict: null, aborted: true };
            }
            if (attempt < FRAME_FETCH_MAX_ATTEMPTS) {
              await new Promise((resolve) => setTimeout(resolve, FRAME_RETRY_DELAY_MS));
              continue;
            }
            return { url: null, conflict: null, aborted: false };
          }
        }
        return { url: null, conflict: null, aborted: false };
      },

      _pushSplitUndoSnapshot() {
        const modal = this.splitModal;
        if (!modal) return;
        modal.undoSnapshot = {
          mode: modal.mode,
          cutPointsMs: [...modal.cutPointsMs],
          segments: modal.segments.map((s) => ({ ...s })),
          mergeKeptSegments: Boolean(modal.mergeKeptSegments),
          chapterSplitNumbers: modal.chapterSplitNumbers ? [...modal.chapterSplitNumbers] : null,
          splitAllChapters: Boolean(modal.splitAllChapters),
        };
      },

      undoSplitEdit() {
        const modal = this.splitModal;
        if (!modal || !modal.undoSnapshot) return;
        const snap = modal.undoSnapshot;
        modal.undoSnapshot = null;
        modal.mode = snap.mode;
        modal.cutPointsMs = snap.cutPointsMs;
        modal.segments = snap.segments;
        modal.mergeKeptSegments = snap.mergeKeptSegments;
        modal.chapterSplitNumbers = snap.chapterSplitNumbers;
        modal.splitAllChapters = snap.splitAllChapters;
        this.scheduleSplitPreview();
      },

      async openSplitModal(file) {
        if (!file || !file.id) return;
        this.closeSplitModal();
        const rawDurationUs = Number(
          file.duration_us || (file.container && file.container.duration_us) || 0
        );
        const rawSizeBytes = Number(
          file.size_bytes || (file.container && file.container.size_bytes) || 0
        );
        const durationMs = Math.max(
          0,
          Math.round(rawDurationUs / C.UNITS.US_PER_MS)
        );
        const baseStem = SJ.stripMediaExtension(file.filename);
        const initialFolder = Ed.normalizeDisplayFolder(file.folder);

        this.splitModal = {
          fileId: file.id,
          filepath: file.filepath,
          filename: file.filename,
          sizeBytes: rawSizeBytes,
          durationMs,
          hasVideo: durationMs > 0,
          videoFingerprint: Ch.buildVideoFingerprint(file),
          baseStem,
          mode: C.SPLIT_JOIN.MODE_TIMELINE,
          destinationFolder: initialFolder,
          deleteOriginal: false,
          // Timeline mode state
          cutPointsMs: [],
          segments: [],
          mergeKeptSegments: false,
          mergedOutputFilename: SJ.computeMergedDefaultFilename(baseStem),
          chapterSplitNumbers: null,
          splitAllChapters: false,
          manualCutInput: "",
          manualCutError: null,
          // Chapters helper state
          chapters: [],
          chaptersLoading: true,
          chaptersPopoverOpen: false,
          selectedChapterNums: [],
          useChapterTitles: true,
          // 3-frame visual peek & timeline hover state (matches Chapter Editor)
          draftPeek: null,
          hoverTimelineMs: null,
          // Scan Scenes grid state (matches Chapter Editor)
          scanOpen: false,
          scanDensity: C.SCENE_PICKER.SCAN_DEFAULT_DENSITY,
          scanTiles: [],
          scanLoading: false,
          scanLoadedCount: 0,
          scanTotalCount: 0,
          scanSelectedTsList: [],
          // Guardrail #1: Completely separate By Size mode state
          maxSizeMb: C.SPLIT_JOIN.SIZE_PRESETS_MB[0],
          sizeBaseFilename: SJ.sanitizeFilenameStem(baseStem),
          // Live preview & CLI command state
          cliOpen: false,
          previewLoading: false,
          previewError: null,
          preview: null,
          submitting: false,
          error: null,
          undoSnapshot: null,
        };
        this._scheduleMobileNavSync();

        try {
          const data = await Api.getFileChapters(file.id);
          if (!this.splitModal || this.splitModal.fileId !== file.id) return;
          this.splitModal.chapters = Ch.sortAndNormalizeChapters(
            Array.isArray(data.chapters) ? data.chapters : [],
            durationMs
          );
        } catch (_err) {
          if (this.splitModal && this.splitModal.fileId === file.id) {
            this.splitModal.chapters = [];
          }
        } finally {
          if (this.splitModal && this.splitModal.fileId === file.id) {
            this.splitModal.chaptersLoading = false;
          }
        }
      },

      closeSplitModal() {
        _clearSplitTimer();
        rt.splitPreviewSeq += 1;
        rt.peekRunSeq += 1;
        rt.scanRunSeq += 1;
        _abortFrames();
        _revokeAllUrls();
        this.splitModal = null;
        this._scheduleMobileNavSync();
      },

      switchSplitToSizeMode(presetMb = null) {
        const modal = this.splitModal;
        if (!modal) return;
        this._pushSplitUndoSnapshot();
        modal.mode = C.SPLIT_JOIN.MODE_SIZE;
        modal.chaptersPopoverOpen = false;
        modal.scanOpen = false;
        modal.draftPeek = null;
        if (presetMb !== null && Number.isFinite(Number(presetMb))) {
          modal.maxSizeMb = Math.round(Number(presetMb));
        }
        this.scheduleSplitPreview();
      },

      switchSplitToTimelineMode() {
        const modal = this.splitModal;
        if (!modal) return;
        modal.mode = C.SPLIT_JOIN.MODE_TIMELINE;
        this.scheduleSplitPreview();
      },

      onSplitTimelineClick(event) {
        const modal = this.splitModal;
        if (!modal || !modal.hasVideo || modal.mode !== C.SPLIT_JOIN.MODE_TIMELINE) return;
        const el = event && event.currentTarget;
        if (!el || typeof el.getBoundingClientRect !== "function") return;
        const rect = el.getBoundingClientRect();
        if (!rect || rect.width <= 0) return;
        const ratio = Math.max(0, Math.min(1, (event.clientX - rect.left) / rect.width));
        const tsMs = Math.round(ratio * modal.durationMs);
        this.openSplitDraftPeek(tsMs);
      },

      onSplitTimelineMove(event) {
        const modal = this.splitModal;
        if (!modal || !modal.hasVideo || modal.mode !== C.SPLIT_JOIN.MODE_TIMELINE) return;
        const el = event && event.currentTarget;
        if (!el || typeof el.getBoundingClientRect !== "function") return;
        const rect = el.getBoundingClientRect();
        if (!rect || rect.width <= 0) return;
        const ratio = Math.max(0, Math.min(1, (event.clientX - rect.left) / rect.width));
        modal.hoverTimelineMs = Math.round(ratio * modal.durationMs);
      },

      onSplitTimelineLeave() {
        if (this.splitModal) {
          this.splitModal.hoverTimelineMs = null;
        }
      },

      handleSplitKeydown(event) {
        const modal = this.splitModal;
        if (
          !modal ||
          !modal.draftPeek ||
          modal.mode !== C.SPLIT_JOIN.MODE_TIMELINE ||
          this.splitJoinConfirmModal ||
          this.folderPickerOpen
        ) {
          return;
        }
        const tag = String((event && event.target && event.target.tagName) || "").toUpperCase();
        if (tag === "INPUT" || tag === "TEXTAREA" || tag === "SELECT") return;
        const key = event.key;
        if (key === "ArrowLeft" || key === "ArrowRight") {
          event.preventDefault();
          const step = event.shiftKey
            ? C.SPLIT_JOIN.KEY_NUDGE_LARGE_SEC
            : C.SPLIT_JOIN.KEY_NUDGE_SMALL_SEC;
          this.nudgeSplitDraftPeek(key === "ArrowLeft" ? -step : step);
        } else if (key === "Enter") {
          event.preventDefault();
          this.addCutAtDraftPeek();
        }
      },

      clearAllSplitCuts() {
        const modal = this.splitModal;
        if (!modal || modal.cutPointsMs.length === 0) return;
        this._pushSplitUndoSnapshot();
        modal.cutPointsMs = [];
        modal.segments = [];
        modal.chapterSplitNumbers = null;
        modal.splitAllChapters = false;
        modal.mergeKeptSegments = false;
        modal.preview = null;
        modal.previewError = null;
        modal.previewLoading = false;
      },

      async openSplitDraftPeek(centerMs) {
        const modal = this.splitModal;
        if (!modal || !modal.hasVideo) return;
        rt.peekRunSeq += 1;
        const seq = rt.peekRunSeq;
        _abortFrames();

        if (modal.draftPeek && Array.isArray(modal.draftPeek.frames)) {
          modal.draftPeek.frames.forEach((f) => _revokeUrl(f.url));
        }
        const safeCenter = Ch.clampFrameTimestampMs(centerMs, modal.durationMs);
        const formattedCenter = Ch.formatChapterTime(safeCenter);
        const stamps = Ch.buildPeekFrameTimestamps(safeCenter, modal.durationMs);
        const offsetSec = C.SCENE_PICKER.PEEK_OFFSET_SEC;
        modal.manualCutInput = formattedCenter;
        modal.manualCutError = null;
        modal.draftPeek = {
          tsMs: safeCenter,
          timeText: formattedCenter,
          loading: true,
          frames: [
            { label: `-${offsetSec}s`, tsMs: stamps[0], url: null, loading: true, isCenter: false },
            { label: "Cut Point", tsMs: stamps[1], url: null, loading: true, isCenter: true },
            { label: `+${offsetSec}s`, tsMs: stamps[2], url: null, loading: true, isCenter: false },
          ],
        };

        const ctrl = new AbortController();
        rt.activeControllers.add(ctrl);
        try {
          for (const frameIdx of DRAFT_PEEK_FETCH_ORDER) {
            if (seq !== rt.peekRunSeq || ctrl.signal.aborted || !this.splitModal || !this.splitModal.draftPeek) return;
            const frame = this.splitModal.draftPeek.frames[frameIdx];
            const mode = frameIdx === DRAFT_PEEK_CENTER_INDEX
              ? C.SCENE_PICKER.MODE_ACCURATE
              : C.SCENE_PICKER.MODE_FAST;
            const res = await this._fetchSplitFrameObjectUrl(frame.tsMs, mode, ctrl.signal);
            if (seq !== rt.peekRunSeq || res.aborted || ctrl.signal.aborted || !this.splitModal || !this.splitModal.draftPeek) {
              _revokeUrl(res.url);
              frame.loading = false;
              return;
            }
            if (res.conflict) {
              _revokeUrl(res.url);
              frame.loading = false;
              this.splitModal.error = res.conflict;
              return;
            }
            frame.url = res.url;
            frame.loading = false;
          }
        } finally {
          rt.activeControllers.delete(ctrl);
          if (seq === rt.peekRunSeq && this.splitModal && this.splitModal.draftPeek) {
            this.splitModal.draftPeek.loading = false;
          }
        }
      },

      nudgeSplitDraftPeek(deltaSec) {
        const modal = this.splitModal;
        if (!modal || !modal.draftPeek) return;
        const minEdgeMs = C.UNITS.MS_PER_SEC;
        const maxEdgeMs = Math.max(minEdgeMs, modal.durationMs - minEdgeMs);
        const nextMs = Math.max(
          minEdgeMs,
          Math.min(
            maxEdgeMs,
            modal.draftPeek.tsMs + Math.round(Number(deltaSec) * C.UNITS.MS_PER_SEC)
          )
        );
        this.openSplitDraftPeek(nextMs);
      },

      selectSplitDraftPeekFrame(frameIdx) {
        const modal = this.splitModal;
        if (!modal || !modal.draftPeek || !modal.draftPeek.frames[frameIdx]) return;
        const target = modal.draftPeek.frames[frameIdx];
        if (!target.isCenter) {
          this.openSplitDraftPeek(target.tsMs);
        }
      },

      commitSplitDraftPeekTime() {
        const modal = this.splitModal;
        if (!modal || !modal.draftPeek) return;
        const parsed = Ch.parseChapterTimeInput(modal.draftPeek.timeText);
        if (parsed === null || parsed <= 0 || (modal.durationMs > 0 && parsed >= modal.durationMs)) {
          modal.draftPeek.timeText = Ch.formatChapterTime(modal.draftPeek.tsMs);
          return;
        }
        this.openSplitDraftPeek(parsed);
      },

      closeSplitDraftPeek() {
        const modal = this.splitModal;
        if (!modal || !modal.draftPeek) return;
        rt.peekRunSeq += 1;
        modal.draftPeek.frames.forEach((f) => _revokeUrl(f.url));
        modal.draftPeek = null;
      },

      _applyCutPoints(newCuts, { chapterSplitNumbers = null, splitAllChapters = false, chapterTitles = null } = {}) {
        const modal = this.splitModal;
        if (!modal) return;
        const normalized = SJ.normalizeCutPoints(newCuts, modal.durationMs);
        modal.cutPointsMs = normalized;
        modal.chapterSplitNumbers = chapterSplitNumbers;
        modal.splitAllChapters = Boolean(splitAllChapters);
        modal.segments = SJ.buildSegmentsFromCuts(
          normalized,
          modal.durationMs,
          modal.baseStem,
          chapterTitles ? [] : modal.segments,
          chapterTitles
        );
        this.scheduleSplitPreview();
      },

      addCutAtDraftPeek() {
        const modal = this.splitModal;
        if (!modal || !modal.draftPeek) return;
        this._pushSplitUndoSnapshot();
        modal.manualCutInput = "";
        modal.manualCutError = null;
        this._applyCutPoints([...modal.cutPointsMs, modal.draftPeek.tsMs]);
      },

      addManualSplitCut() {
        const modal = this.splitModal;
        if (!modal) return;
        const parsed = Ch.parseChapterTimeInput(modal.manualCutInput);
        if (parsed === null || parsed <= 0 || (modal.durationMs > 0 && parsed >= modal.durationMs)) {
          modal.manualCutError = "Enter a valid timestamp inside the movie (e.g. 00:45:00).";
          return;
        }
        modal.manualCutError = null;
        modal.manualCutInput = "";
        this._pushSplitUndoSnapshot();
        this._applyCutPoints([...modal.cutPointsMs, parsed]);
      },

      removeSplitCut(cutMs) {
        const modal = this.splitModal;
        if (!modal) return;
        this._pushSplitUndoSnapshot();
        const nextCuts = modal.cutPointsMs.filter((c) => c !== cutMs);
        this._applyCutPoints(nextCuts);
      },

      onSplitScissorTap(cutMs) {
        const modal = this.splitModal;
        if (!modal) return;
        const now = Date.now();
        const isDoubleTap =
          rt.lastScissorTapCutMs === cutMs &&
          now - rt.lastScissorTapAt <= SCISSOR_DOUBLE_TAP_MS;
        if (isDoubleTap) {
          rt.lastScissorTapCutMs = null;
          rt.lastScissorTapAt = 0;
          this.removeSplitCut(cutMs);
          if (modal.draftPeek && modal.draftPeek.tsMs === cutMs) {
            this.closeSplitDraftPeek();
          }
          if (typeof this.showToast === "function") {
            this.showToast(`Removed cut at ${Ch.formatChapterTime(cutMs)}.`, "info");
          }
          return;
        }
        rt.lastScissorTapCutMs = cutMs;
        rt.lastScissorTapAt = now;
        this.openSplitDraftPeek(cutMs);
      },

      toggleSplitSegmentKeep(idx) {
        const modal = this.splitModal;
        if (!modal || !modal.segments[idx]) return;
        this._pushSplitUndoSnapshot();
        modal.segments[idx].keep = !modal.segments[idx].keep;
        modal.chapterSplitNumbers = null;
        modal.splitAllChapters = false;
        this.scheduleSplitPreview();
      },

      applySplitAllChapters() {
        const modal = this.splitModal;
        if (!modal || !Array.isArray(modal.chapters) || modal.chapters.length < 2) return;
        this._pushSplitUndoSnapshot();
        const cuts = modal.chapters.slice(1).map((ch) => ch.start_ms);
        const titles = modal.useChapterTitles
          ? modal.chapters.map((ch) => ch.title)
          : null;
        modal.chaptersPopoverOpen = false;
        this._applyCutPoints(cuts, {
          splitAllChapters: true,
          chapterSplitNumbers: modal.chapters.slice(1).map((_c, idx) => idx + 2),
          chapterTitles: titles,
        });
      },

      toggleSplitChapterSelection(chapterNum) {
        const modal = this.splitModal;
        if (!modal) return;
        const num = Number(chapterNum);
        const exists = modal.selectedChapterNums.includes(num);
        modal.selectedChapterNums = exists
          ? modal.selectedChapterNums.filter((n) => n !== num)
          : [...modal.selectedChapterNums, num].sort((a, b) => a - b);
      },

      applySelectedChapterCuts() {
        const modal = this.splitModal;
        if (!modal || modal.selectedChapterNums.length === 0) return;
        const nums = [...modal.selectedChapterNums].sort((a, b) => a - b);
        const cuts = nums
          .map((n) => modal.chapters[n - 1] && modal.chapters[n - 1].start_ms)
          .filter((ms) => Number.isFinite(ms) && ms > 0);
        if (cuts.length === 0) return;
        this._pushSplitUndoSnapshot();
        const titles = modal.useChapterTitles
          ? [
              modal.chapters[0] ? modal.chapters[0].title : "Part 01",
              ...nums.map((n) => (modal.chapters[n - 1] ? modal.chapters[n - 1].title : "")),
            ]
          : null;
        modal.chaptersPopoverOpen = false;
        this._applyCutPoints(cuts, {
          chapterSplitNumbers: nums,
          splitAllChapters: false,
          chapterTitles: titles,
        });
      },

      toggleSplitScanScenes() {
        const modal = this.splitModal;
        if (!modal || !modal.hasVideo) return;
        modal.scanOpen = !modal.scanOpen;
        modal.chaptersPopoverOpen = false;
        if (!modal.scanOpen) {
          this.stopSplitScanScenesGrid();
          return;
        }
        if (modal.scanTiles.length === 0 || modal.scanTiles.some((t) => !t.url)) {
          this.loadSplitScanScenesGrid();
        }
      },

      async loadSplitScanScenesGrid({ reset = false } = {}) {
        const modal = this.splitModal;
        if (!modal || !modal.hasVideo) return;
        rt.scanRunSeq += 1;
        const seq = rt.scanRunSeq;
        _abortFrames();

        if (reset || modal.scanTiles.length === 0) {
          modal.scanTiles.forEach((t) => _revokeUrl(t.url));
          const slots = Ch.buildScanSceneSlots(modal.durationMs, modal.scanDensity);
          modal.scanTiles = slots.map((tsMs) => ({
            tsMs,
            timeText: Ch.formatChapterTime(tsMs),
            url: null,
            loading: true,
            failed: false,
          }));
          modal.scanTotalCount = slots.length;
          modal.scanLoadedCount = 0;
        }

        const hasMissing = modal.scanTiles.some((t) => !t.url);
        modal.scanLoading = hasMissing;
        if (!hasMissing) return;

        const ctrl = new AbortController();
        rt.activeControllers.add(ctrl);
        try {
          for (let i = 0; i < modal.scanTiles.length; i += 1) {
            if (seq !== rt.scanRunSeq || ctrl.signal.aborted || !this.splitModal) return;
            const tile = this.splitModal.scanTiles[i];
            if (tile.url) continue;
            tile.loading = true;
            tile.failed = false;
            const res = await this._fetchSplitFrameObjectUrl(
              tile.tsMs,
              C.SCENE_PICKER.MODE_FAST,
              ctrl.signal
            );
            if (
              seq !== rt.scanRunSeq ||
              res.aborted ||
              ctrl.signal.aborted ||
              !this.splitModal
            ) {
              _revokeUrl(res.url);
              tile.loading = false;
              return;
            }
            if (res.conflict) {
              _revokeUrl(res.url);
              tile.loading = false;
              this.splitModal.error = res.conflict;
              return;
            }
            tile.loading = false;
            if (res.url) {
              tile.url = res.url;
              tile.failed = false;
              this.splitModal.scanLoadedCount += 1;
            } else {
              tile.failed = true;
            }
          }
        } finally {
          rt.activeControllers.delete(ctrl);
          if (seq === rt.scanRunSeq && this.splitModal) {
            this.splitModal.scanTiles.forEach((t) => {
              if (!t.url) t.loading = false;
            });
            this.splitModal.scanLoading = false;
          }
        }
      },

      selectSplitScanDensity(density) {
        const modal = this.splitModal;
        if (!modal) return;
        const parsed = parseInt(String(density || ""), 10);
        if (!C.SCENE_PICKER.SCAN_DENSITY_PRESETS.includes(parsed)) return;
        if (modal.scanDensity === parsed && modal.scanTiles.length > 0) {
          if (modal.scanTiles.some((t) => !t.url)) {
            this.loadSplitScanScenesGrid({ reset: false });
          }
          return;
        }
        modal.scanDensity = parsed;
        modal.scanSelectedTsList = [];
        this.loadSplitScanScenesGrid({ reset: true });
      },

      stopSplitScanScenesGrid() {
        rt.scanRunSeq += 1;
        _abortFrames();
        if (this.splitModal) {
          this.splitModal.scanLoading = false;
        }
      },

      fineTuneSplitScanTile(tsMs) {
        const modal = this.splitModal;
        if (!modal) return;
        modal.scanOpen = false;
        this.openSplitDraftPeek(tsMs);
      },

      toggleSplitScanTileSelection(tsMs) {
        const modal = this.splitModal;
        if (!modal || tsMs <= 0) return;
        const exists = modal.scanSelectedTsList.includes(tsMs);
        modal.scanSelectedTsList = exists
          ? modal.scanSelectedTsList.filter((t) => t !== tsMs)
          : [...modal.scanSelectedTsList, tsMs].sort((a, b) => a - b);
      },

      addSelectedSplitScanCuts() {
        const modal = this.splitModal;
        if (!modal || modal.scanSelectedTsList.length === 0) return;
        this._pushSplitUndoSnapshot();
        const merged = [...modal.cutPointsMs, ...modal.scanSelectedTsList];
        modal.scanSelectedTsList = [];
        modal.scanOpen = false;
        this._applyCutPoints(merged);
      },

      scheduleSplitPreview() {
        _clearSplitTimer();
        const modal = this.splitModal;
        if (!modal) return;
        const cfg = SJ.buildSplitPayload(modal);
        if (!cfg) {
          modal.preview = null;
          modal.previewError = null;
          modal.previewLoading = false;
          return;
        }
        modal.previewLoading = true;
        const delayMs = C.SPLIT_JOIN.PREVIEW_DEBOUNCE_MS || 200;
        rt.splitPreviewTimer = setTimeout(() => {
          rt.splitPreviewTimer = null;
          this.refreshSplitPreview();
        }, delayMs);
      },

      async refreshSplitPreview() {
        const modal = this.splitModal;
        if (!modal) return;
        const cfg = SJ.buildSplitPayload(modal);
        if (!cfg) {
          modal.preview = null;
          modal.previewError = null;
          return;
        }
        rt.splitPreviewSeq += 1;
        const seq = rt.splitPreviewSeq;
        modal.previewLoading = true;
        modal.previewError = null;
        try {
          const data = await Api.previewSplitFile(modal.fileId, cfg);
          if (seq !== rt.splitPreviewSeq || !this.splitModal) return;
          this.splitModal.preview = data;
        } catch (err) {
          if (seq !== rt.splitPreviewSeq || !this.splitModal) return;
          this.splitModal.preview = null;
          this.splitModal.previewError = (err && err.message) || "Failed to preview split.";
        } finally {
          if (seq === rt.splitPreviewSeq && this.splitModal) {
            this.splitModal.previewLoading = false;
          }
        }
      },

      splitKeptCount() {
        const modal = this.splitModal;
        if (!modal || !Array.isArray(modal.segments)) return 0;
        return modal.segments.filter((s) => s.keep).length;
      },

      splitShowMergeToggle() {
        const modal = this.splitModal;
        if (!modal || !Array.isArray(modal.segments)) return false;
        const kept = this.splitKeptCount();
        return kept >= 2 && kept < modal.segments.length;
      },

      splitEstimatedSizeParts() {
        const modal = this.splitModal;
        if (!modal) return 0;
        return SJ.estimateSizeSplitCount(modal.sizeBytes, modal.maxSizeMb);
      },

      splitSizeExceedsFile() {
        const modal = this.splitModal;
        if (!modal || modal.mode !== C.SPLIT_JOIN.MODE_SIZE) return false;
        return SJ.isSizeTargetExceedingFile(modal.sizeBytes, modal.maxSizeMb);
      },

      splitSubmitLabel() {
        const modal = this.splitModal;
        if (!modal) return "Split / Trim";
        if (modal.submitting) return "Queueing…";
        if (modal.mode === C.SPLIT_JOIN.MODE_SIZE) {
          const est = this.splitEstimatedSizeParts();
          return est > 0
            ? `Split by Size (~${est} ${est === 1 ? "Part" : "Parts"})`
            : "Split by Size";
        }
        const total = Array.isArray(modal.segments) ? modal.segments.length : 0;
        const kept = this.splitKeptCount();
        if (total === 0 || kept === 0) return "Split / Trim";
        if (kept < total) {
          if (modal.mergeKeptSegments && kept >= 2) {
            return "Trim & Merge into 1 File";
          }
          if (kept === 1) return "Trim to 1 File";
          return `Extract ${kept} Segments`;
        }
        return `Split into ${kept} Files`;
      },

      autoRenameSplitCollisions() {
        const modal = this.splitModal;
        if (!modal || !modal.preview || !Array.isArray(modal.preview.collisions)) return;
        const colSet = new Set(modal.preview.collisions.map((c) => String(c || "").toLowerCase()));
        if (colSet.size === 0) return;
        this._pushSplitUndoSnapshot();
        if (modal.mode === C.SPLIT_JOIN.MODE_SIZE) {
          modal.sizeBaseFilename = SJ.appendStemCollisionSuffix(
            modal.sizeBaseFilename || modal.baseStem
          );
          this.scheduleSplitPreview();
          return;
        }
        if (this.splitShowMergeToggle() && modal.mergeKeptSegments) {
          modal.mergedOutputFilename = SJ.appendCollisionSuffix(
            modal.mergedOutputFilename,
            colSet
          );
          this.scheduleSplitPreview();
          return;
        }
        const usedLower = new Set(
          modal.segments
            .filter((s) => s.keep)
            .map((s) => SJ.ensureMkvFilename(s.filename, modal.baseStem).toLowerCase())
        );
        colSet.forEach((c) => usedLower.add(c));
        modal.segments.forEach((seg) => {
          if (!seg.keep) return;
          const ensured = SJ.ensureMkvFilename(seg.filename, modal.baseStem);
          if (colSet.has(ensured.toLowerCase())) {
            const nextName = SJ.appendCollisionSuffix(ensured, usedLower);
            usedLower.add(nextName.toLowerCase());
            seg.filename = nextName;
            seg.customName = true;
          }
        });
        this.scheduleSplitPreview();
      },

      splitTimelinePercent(ms) {
        const modal = this.splitModal;
        if (!modal || !modal.durationMs || modal.durationMs <= 0) return 0;
        const pct = (Number(ms || 0) / modal.durationMs) * C.JOB_UI.MAX_PROGRESS_PCT;
        return Math.max(0, Math.min(C.JOB_UI.MAX_PROGRESS_PCT, pct));
      },

      splitSegmentWidthPercent(seg) {
        const modal = this.splitModal;
        if (!modal || !modal.durationMs || modal.durationMs <= 0 || !seg) return 0;
        const end = seg.end_ms === null || seg.end_ms === undefined ? modal.durationMs : seg.end_ms;
        const span = Math.max(0, end - Number(seg.start_ms || 0));
        return Math.max(0, Math.min(C.JOB_UI.MAX_PROGRESS_PCT, (span / modal.durationMs) * C.JOB_UI.MAX_PROGRESS_PCT));
      },

      async copySplitCliCommand() {
        const cmd = this.splitModal && this.splitModal.preview && this.splitModal.preview.command;
        if (!cmd) return;
        await this._copyTextToClipboard(cmd, "Split CLI command copied.");
      },

      splitCanSubmit() {
        const modal = this.splitModal;
        if (!modal || modal.submitting || modal.previewLoading || modal.previewError) {
          return false;
        }
        const cfg = SJ.buildSplitPayload(modal);
        if (!cfg) return false;
        if (!modal.preview) return false;
        if (modal.preview.collisions && modal.preview.collisions.length > 0) return false;
        if (modal.preview.disk_space_ok === false) return false;
        return true;
      },

      closeSplitJoinConfirmModal() {
        this.splitJoinConfirmModal = null;
        this._scheduleMobileNavSync();
      },

      async confirmSplitJoinDelete() {
        const pending = this.splitJoinConfirmModal;
        if (!pending) return;
        this.closeSplitJoinConfirmModal();
        if (pending.kind === "split") {
          await this._executeSplitSubmit();
        } else if (pending.kind === "join") {
          await this._executeJoinSubmit();
        }
      },

      async submitSplitJob() {
        const modal = this.splitModal;
        if (!modal || !this.splitCanSubmit()) return;
        const cfg = SJ.buildSplitPayload(modal);
        if (!cfg) return;
        if (
          cfg.delete_original &&
          this.userSettings &&
          this.userSettings.confirm_delete_file !== false
        ) {
          this.splitJoinConfirmModal = {
            kind: "split",
            title: "Delete Original After Split?",
            message: `Original file "${modal.filename}" will be permanently deleted once all split outputs are verified and committed.`,
            confirmLabel: "Split & Delete Original",
          };
          this._scheduleMobileNavSync();
          return;
        }
        await this._executeSplitSubmit();
      },

      async _executeSplitSubmit() {
        const modal = this.splitModal;
        if (!modal || modal.submitting) return;
        const cfg = SJ.buildSplitPayload(modal);
        if (!cfg) return;
        modal.submitting = true;
        modal.error = null;
        try {
          const res = await Api.enqueueSplitFile(modal.fileId, cfg);
          const count = (res && res.planned_outputs && res.planned_outputs.length) || 1;
          this.closeSplitModal();
          this.showToast(`Queued split (${count} output${count === 1 ? "" : "s"}).`, "success");
          await this.loadJobs();
          this.openJobsDrawer();
        } catch (err) {
          if (this.splitModal) {
            this.splitModal.error = (err && err.message) || "Failed to queue split job.";
          }
        } finally {
          if (this.splitModal) {
            this.splitModal.submitting = false;
          }
        }
      },

      // ------------------------------------------------------------------
      // Join / Append Sheet Controller
      // ------------------------------------------------------------------
      async openJoinModal(fileIds) {
        const ids = Array.isArray(fileIds) ? fileIds.map(Number).filter(Boolean) : [];
        if (ids.length < C.SPLIT_JOIN.JOIN_MIN_FILES) {
          this.showToast("Select at least 2 files to join.", "error");
          return;
        }
        const byId = new Map();
        (this.files || []).forEach((f) => {
          if (f && f.id) byId.set(Number(f.id), f);
        });
        const selected = [];
        for (const id of ids) {
          const cached = byId.get(id);
          if (cached) {
            selected.push(cached);
            continue;
          }
          // Fix #6: Fetch off-page selected file metadata instead of silently dropping it
          if (Api && typeof Api.getFileDetail === "function") {
            try {
              const detail = await Api.getFileDetail(id);
              if (detail && detail.id) {
                selected.push({
                  id: detail.id,
                  filepath: detail.filepath,
                  filename: detail.filename,
                  folder: detail.folder,
                  size_bytes: Number(
                    detail.size_bytes || (detail.container && detail.container.size_bytes) || 0
                  ),
                  duration_us: Number(
                    detail.duration_us || (detail.container && detail.container.duration_us) || 0
                  ),
                  resolution: detail.resolution || null,
                  video_codec: detail.video_codec || null,
                });
              }
            } catch (_err) {
              // Skip missing/inaccessible ID
            }
          }
        }
        if (selected.length < C.SPLIT_JOIN.JOIN_MIN_FILES) {
          this.showToast("Select at least 2 accessible files to join.", "error");
          return;
        }
        this.closeJoinModal();
        const ordered = SJ.naturalSortJoinFiles(selected);
        const destFolder = Ed.normalizeDisplayFolder(ordered[0].folder);
        const outputFilename = SJ.suggestJoinedFilename(ordered);

        this.joinModal = {
          parts: ordered.map((f) => ({
            id: f.id,
            filepath: f.filepath,
            filename: f.filename,
            size_bytes: Number(f.size_bytes || 0),
            duration_us: Number(f.duration_us || 0),
            resolution: f.resolution || null,
            video_codec: f.video_codec || null,
          })),
          dragIndex: null,
          dragOverIndex: null,
          destinationFolder: destFolder,
          outputFilename,
          generateBoundaryChapters: true,
          deleteOriginals: false,
          cliOpen: false,
          previewLoading: false,
          previewError: null,
          preview: null,
          submitting: false,
          error: null,
        };
        this._scheduleMobileNavSync();
        this.refreshJoinPreview();
      },

      closeJoinModal() {
        _clearJoinTimer();
        rt.joinPreviewSeq += 1;
        this.joinModal = null;
        this._scheduleMobileNavSync();
      },

      moveJoinPart(index, delta) {
        const modal = this.joinModal;
        if (!modal || !Array.isArray(modal.parts)) return;
        const target = index + delta;
        if (target < 0 || target >= modal.parts.length) return;
        const copy = [...modal.parts];
        const [moved] = copy.splice(index, 1);
        copy.splice(target, 0, moved);
        modal.parts = copy;
        this.scheduleJoinPreview();
      },

      sortJoinPartsNatural() {
        const modal = this.joinModal;
        if (!modal || !Array.isArray(modal.parts)) return;
        modal.parts = SJ.naturalSortJoinFiles(modal.parts);
        this.scheduleJoinPreview();
      },

      reverseJoinParts() {
        const modal = this.joinModal;
        if (!modal || !Array.isArray(modal.parts)) return;
        modal.parts = [...modal.parts].reverse();
        this.scheduleJoinPreview();
      },

      onJoinPartDragStart(index, event) {
        const modal = this.joinModal;
        if (!modal) return;
        modal.dragIndex = index;
        modal.dragOverIndex = index;
        if (event && event.dataTransfer) {
          event.dataTransfer.effectAllowed = "move";
          try {
            event.dataTransfer.setData("text/plain", String(index));
          } catch (_err) {
            // Ignore restricted dataTransfer
          }
        }
      },

      onJoinPartDragOver(index, event) {
        const modal = this.joinModal;
        if (!modal || modal.dragIndex === null) return;
        if (event && typeof event.preventDefault === "function") {
          event.preventDefault();
        }
        modal.dragOverIndex = index;
      },

      onJoinPartDrop(targetIndex, event) {
        const modal = this.joinModal;
        if (!modal || modal.dragIndex === null) return;
        if (event && typeof event.preventDefault === "function") {
          event.preventDefault();
        }
        const fromIndex = modal.dragIndex;
        modal.dragIndex = null;
        modal.dragOverIndex = null;
        if (fromIndex === targetIndex || targetIndex < 0 || targetIndex >= modal.parts.length) {
          return;
        }
        const copy = [...modal.parts];
        const [moved] = copy.splice(fromIndex, 1);
        copy.splice(targetIndex, 0, moved);
        modal.parts = copy;
        this.scheduleJoinPreview();
      },

      onJoinPartDragEnd() {
        if (this.joinModal) {
          this.joinModal.dragIndex = null;
          this.joinModal.dragOverIndex = null;
        }
      },

      removeJoinPart(index) {
        const modal = this.joinModal;
        if (!modal || modal.parts.length <= C.SPLIT_JOIN.JOIN_MIN_FILES) return;
        modal.parts = modal.parts.filter((_p, i) => i !== index);
        this.scheduleJoinPreview();
      },

      scheduleJoinPreview() {
        _clearJoinTimer();
        const modal = this.joinModal;
        if (!modal) return;
        modal.previewLoading = true;
        const delayMs = C.SPLIT_JOIN.PREVIEW_DEBOUNCE_MS || 200;
        rt.joinPreviewTimer = setTimeout(() => {
          rt.joinPreviewTimer = null;
          this.refreshJoinPreview();
        }, delayMs);
      },

      async refreshJoinPreview() {
        const modal = this.joinModal;
        if (!modal || modal.parts.length < C.SPLIT_JOIN.JOIN_MIN_FILES) return;
        const cleanOut = SJ.ensureMkvFilename(modal.outputFilename, "Joined");
        rt.joinPreviewSeq += 1;
        const seq = rt.joinPreviewSeq;
        modal.previewLoading = true;
        modal.previewError = null;
        try {
          const data = await Api.previewJoinFiles({
            file_ids: modal.parts.map((p) => p.id),
            destination_folder: modal.destinationFolder || "/",
            output_filename: cleanOut,
            generate_boundary_chapters: Boolean(modal.generateBoundaryChapters),
            delete_originals: Boolean(modal.deleteOriginals),
          });
          if (seq !== rt.joinPreviewSeq || !this.joinModal) return;
          this.joinModal.preview = data;
        } catch (err) {
          if (seq !== rt.joinPreviewSeq || !this.joinModal) return;
          this.joinModal.preview = null;
          this.joinModal.previewError = (err && err.message) || "Failed to analyze join compatibility.";
        } finally {
          if (seq === rt.joinPreviewSeq && this.joinModal) {
            this.joinModal.previewLoading = false;
          }
        }
      },

      joinTotalDurationUs() {
        const modal = this.joinModal;
        if (!modal || !Array.isArray(modal.parts)) return 0;
        return modal.parts.reduce((acc, p) => acc + Number(p.duration_us || 0), 0);
      },

      joinTotalSizeBytes() {
        const modal = this.joinModal;
        if (!modal || !Array.isArray(modal.parts)) return 0;
        return modal.parts.reduce((acc, p) => acc + Number(p.size_bytes || 0), 0);
      },

      async copyJoinCliCommand() {
        const cmd = this.joinModal && this.joinModal.preview && this.joinModal.preview.command;
        if (!cmd) return;
        await this._copyTextToClipboard(cmd, "Join CLI command copied.");
      },

      async _copyTextToClipboard(text, successMsg) {
        const value = String(text || "");
        if (!value) return;
        if (typeof this._writeTextToClipboard === "function") {
          const ok = await this._writeTextToClipboard(value);
          if (ok) {
            this.showToast(successMsg, "success");
            return;
          }
        }
        this.showToast("Copy unavailable in this browser context.", "error");
      },

      joinPartPreviewInfo(fileId) {
        const modal = this.joinModal;
        if (!modal || !modal.preview || !Array.isArray(modal.preview.parts)) return null;
        return modal.preview.parts.find((p) => Number(p.file_id) === Number(fileId)) || null;
      },

      joinPartHasError(partIndex) {
        const modal = this.joinModal;
        if (!modal || !modal.preview || !Array.isArray(modal.preview.issues)) return false;
        return modal.preview.issues.some(
          (issue) => issue && issue.severity === "error" && issue.part_index === partIndex
        );
      },

      autoRenameJoinCollision() {
        const modal = this.joinModal;
        if (!modal) return;
        modal.outputFilename = SJ.appendCollisionSuffix(modal.outputFilename);
        this.scheduleJoinPreview();
      },

      joinCanSubmit() {
        const modal = this.joinModal;
        if (!modal || modal.submitting || modal.previewLoading) return false;
        if (!modal.preview || !modal.preview.can_join) return false;
        if (modal.preview.collision_exists || modal.preview.disk_space_ok === false) return false;
        return Boolean(String(modal.outputFilename || "").trim());
      },

      async submitJoinJob() {
        const modal = this.joinModal;
        if (!modal || !this.joinCanSubmit()) return;
        const cleanOut = SJ.ensureMkvFilename(modal.outputFilename, "Joined");
        if (
          modal.deleteOriginals &&
          this.userSettings &&
          this.userSettings.confirm_delete_file !== false
        ) {
          this.splitJoinConfirmModal = {
            kind: "join",
            title: `Delete ${modal.parts.length} Original Parts?`,
            message: `All ${modal.parts.length} original source files will be permanently deleted once "${cleanOut}" is verified and saved.`,
            confirmLabel: "Join & Delete Originals",
          };
          this._scheduleMobileNavSync();
          return;
        }
        await this._executeJoinSubmit();
      },

      async _executeJoinSubmit() {
        const modal = this.joinModal;
        if (!modal || modal.submitting) return;
        const cleanOut = SJ.ensureMkvFilename(modal.outputFilename, "Joined");
        modal.submitting = true;
        modal.error = null;
        try {
          const res = await Api.enqueueJoinFiles({
            file_ids: modal.parts.map((p) => p.id),
            destination_folder: modal.destinationFolder || "/",
            output_filename: cleanOut,
            generate_boundary_chapters: Boolean(modal.generateBoundaryChapters),
            delete_originals: Boolean(modal.deleteOriginals),
          });
          this.closeJoinModal();
          this.clearSelection();
          this.showToast(
            `Queued join of ${res.part_count} parts → ${cleanOut}.`,
            "success"
          );
          await this.loadJobs();
          this.openJobsDrawer();
        } catch (err) {
          if (this.joinModal) {
            this.joinModal.error = (err && err.message) || "Failed to queue join job.";
          }
        } finally {
          if (this.joinModal) {
            this.joinModal.submitting = false;
          }
        }
      },
    };
  }

  global.MKVForgeSplitJoinController = Object.freeze({
    createMethods,
  });
})(window);
