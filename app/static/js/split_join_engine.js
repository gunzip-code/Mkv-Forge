/* Pure, zero-DOM engine for MKV Split / Trim and Join / Append. */

(function attachSplitJoinEngine(global) {
  const { SPLIT_JOIN, UNITS } = global.MKVForgeConstants;

  const INVALID_FILENAME_CHARS_RE = /[<>:"/\\|?*\x00-\x1f]/g;
  const PART_SUFFIX_RE = /[\s._-]*(?:part|pt|disc|disk|cd)[\s._-]*0*\d+$/i;
  const NUMERIC_SUFFIX_RE = /[\s._-]+0*\d{1,3}$/;
  const COLLISION_NUM_RE = /\s*\((\d+)\)$/;
  const PAD_TWO = 2;
  const PAD_THREE = 3;
  const HUNDRED_PARTS = 100;
  const BYTES_PER_MIB = SPLIT_JOIN.BYTES_PER_MIB || 1024 * 1024;

  function stripMediaExtension(filename) {
    const raw = String(filename || "").trim();
    const dot = raw.lastIndexOf(".");
    return dot > 0 ? raw.slice(0, dot) : raw || "output";
  }

  function sanitizeFilenameStem(rawStem, fallback = "output") {
    const cleaned = String(rawStem || "")
      .replace(INVALID_FILENAME_CHARS_RE, " ")
      .replace(/\s+/g, " ")
      .trim()
      .replace(/^\.+/, "");
    return cleaned || fallback;
  }

  function ensureMkvFilename(rawName, fallbackStem = "output") {
    const cleaned = String(rawName || "").trim();
    if (!cleaned) return `${sanitizeFilenameStem(fallbackStem)}.mkv`;
    const noSlash = cleaned.replace(/[\\/]/g, " ").trim().replace(/^\.+/, "");
    if (!noSlash) return `${sanitizeFilenameStem(fallbackStem)}.mkv`;
    return noSlash.toLowerCase().endsWith(".mkv") ? noSlash : `${noSlash}.mkv`;
  }

  function normalizeCutPoints(cutPointsMs, durationMs) {
    if (!Array.isArray(cutPointsMs) || cutPointsMs.length === 0) return [];
    const hasDur = Number.isFinite(Number(durationMs)) && Number(durationMs) > 0;
    const maxCut = hasDur ? Math.floor(Number(durationMs)) - 1 : null;
    const unique = new Set();
    for (const raw of cutPointsMs) {
      const val = Math.round(Number(raw));
      if (!Number.isFinite(val) || val <= 0) continue;
      if (maxCut !== null && val >= maxCut) continue;
      unique.add(val);
    }
    return Array.from(unique)
      .sort((a, b) => a - b)
      .slice(0, SPLIT_JOIN.MAX_CUTS);
  }

  function buildSegmentsFromCuts(
    cutPointsMs,
    durationMs,
    baseStem,
    existingSegments = [],
    chapterTitlesByIdx = null
  ) {
    const cuts = normalizeCutPoints(cutPointsMs, durationMs);
    if (cuts.length === 0) return [];
    const safeStem = sanitizeFilenameStem(baseStem, "movie");
    const totalSegs = cuts.length + 1;
    const padWidth = totalSegs >= HUNDRED_PARTS ? PAD_THREE : PAD_TWO;

    const prevByStart = new Map();
    if (Array.isArray(existingSegments)) {
      for (const seg of existingSegments) {
        if (seg && Number.isFinite(Number(seg.start_ms))) {
          prevByStart.set(Math.round(Number(seg.start_ms)), seg);
        }
      }
    }

    const segments = [];
    for (let i = 0; i < totalSegs; i += 1) {
      const startMs = i === 0 ? 0 : cuts[i - 1];
      const endMs = i === totalSegs - 1 ? null : cuts[i];
      const prev = prevByStart.get(startMs);
      const partNum = String(i + 1).padStart(padWidth, "0");
      const rawChapterTitle =
        Array.isArray(chapterTitlesByIdx) && chapterTitlesByIdx[i]
          ? sanitizeFilenameStem(chapterTitlesByIdx[i], "")
          : "";
      const defaultName = rawChapterTitle
        ? `${safeStem} - ${partNum} - ${rawChapterTitle}.mkv`
        : `${safeStem} - Part ${partNum}.mkv`;

      segments.push({
        index: i,
        start_ms: startMs,
        end_ms: endMs,
        keep: prev ? Boolean(prev.keep) : true,
        filename:
          prev && prev.customName && prev.filename
            ? String(prev.filename)
            : defaultName,
        customName: Boolean(prev && prev.customName),
      });
    }
    return segments;
  }

  function computeMergedDefaultFilename(baseStem) {
    return `${sanitizeFilenameStem(baseStem, "movie")} - Trimmed.mkv`;
  }

  function naturalSortJoinFiles(files) {
    if (!Array.isArray(files)) return [];
    return [...files].sort((a, b) =>
      String((a && a.filename) || "").localeCompare(
        String((b && b.filename) || ""),
        undefined,
        { numeric: true, sensitivity: "base" }
      )
    );
  }

  function suggestJoinedFilename(files) {
    if (!Array.isArray(files) || files.length === 0) return "Joined.mkv";
    const firstStem = stripMediaExtension(files[0].filename || "Joined");
    const strippedPart = firstStem.replace(PART_SUFFIX_RE, "").trim();
    if (strippedPart && strippedPart !== firstStem) {
      return `${sanitizeFilenameStem(strippedPart)}.mkv`;
    }
    const strippedNum = firstStem.replace(NUMERIC_SUFFIX_RE, "").trim();
    if (strippedNum && strippedNum !== firstStem && strippedNum.length >= 3) {
      return `${sanitizeFilenameStem(strippedNum)} - Joined.mkv`;
    }
    return `${sanitizeFilenameStem(firstStem)} - Joined.mkv`;
  }

  function estimateSizeSplitCount(fileSizeBytes, maxSizeMb) {
    const sizeBytes = Number(fileSizeBytes || 0);
    const mb = Number(maxSizeMb || 0);
    if (!Number.isFinite(sizeBytes) || sizeBytes <= 0 || !Number.isFinite(mb) || mb < SPLIT_JOIN.MIN_SIZE_MB) {
      return 0;
    }
    const chunkBytes = mb * BYTES_PER_MIB;
    return Math.min(SPLIT_JOIN.MAX_PARTS_GUARD, Math.max(1, Math.ceil(sizeBytes / chunkBytes)));
  }

  function isSizeTargetExceedingFile(fileSizeBytes, maxSizeMb) {
    const sizeBytes = Number(fileSizeBytes || 0);
    const mb = Number(maxSizeMb || 0);
    if (!Number.isFinite(sizeBytes) || sizeBytes <= 0 || !Number.isFinite(mb) || mb < SPLIT_JOIN.MIN_SIZE_MB) {
      return false;
    }
    return mb * BYTES_PER_MIB >= sizeBytes;
  }

  function appendStemCollisionSuffix(rawStem) {
    const stem = sanitizeFilenameStem(rawStem, "output");
    const match = COLLISION_NUM_RE.exec(stem);
    if (match) {
      const nextNum = parseInt(match[1], 10) + 1;
      const base = stem.slice(0, match.index).trim() || "output";
      return `${base} (${nextNum})`;
    }
    return `${stem} (2)`;
  }

  function appendCollisionSuffix(filename, existingLowerSet = null) {
    const ensured = ensureMkvFilename(filename, "output");
    const stem = stripMediaExtension(ensured);
    let candidateStem = appendStemCollisionSuffix(stem);
    let candidate = `${candidateStem}.mkv`;
    let guard = 0;
    while (
      existingLowerSet &&
      typeof existingLowerSet.has === "function" &&
      existingLowerSet.has(candidate.toLowerCase()) &&
      guard < SPLIT_JOIN.MAX_PARTS_GUARD
    ) {
      candidateStem = appendStemCollisionSuffix(candidateStem);
      candidate = `${candidateStem}.mkv`;
      guard += 1;
    }
    return candidate;
  }

  function buildSplitPayload(modal) {
    if (!modal) return null;
    const destFolder = String(modal.destinationFolder || "/").trim() || "/";
    if (modal.mode === SPLIT_JOIN.MODE_SIZE) {
      const mb = Math.round(Number(modal.maxSizeMb || 0));
      const base = sanitizeFilenameStem(modal.sizeBaseFilename || modal.baseStem || "movie");
      if (!Number.isFinite(mb) || mb < SPLIT_JOIN.MIN_SIZE_MB || mb > SPLIT_JOIN.MAX_SIZE_MB) {
        return null;
      }
      return {
        mode: SPLIT_JOIN.MODE_SIZE,
        destination_folder: destFolder,
        delete_original: Boolean(modal.deleteOriginal),
        max_size_mb: mb,
        base_filename: base,
      };
    }

    const cuts = normalizeCutPoints(modal.cutPointsMs, modal.durationMs);
    const segments = Array.isArray(modal.segments) ? modal.segments : [];
    if (cuts.length === 0 || segments.length !== cuts.length + 1) return null;
    const kept = segments.filter((s) => s.keep);
    if (kept.length === 0) return null;

    const mergeKept = Boolean(modal.mergeKeptSegments) && kept.length >= 2;
    return {
      mode: SPLIT_JOIN.MODE_TIMELINE,
      destination_folder: destFolder,
      delete_original: Boolean(modal.deleteOriginal),
      cut_points_ms: cuts,
      segments: segments.map((s) => ({
        start_ms: Math.round(Number(s.start_ms || 0)),
        end_ms: s.end_ms === null || s.end_ms === undefined ? null : Math.round(Number(s.end_ms)),
        keep: Boolean(s.keep),
        filename: ensureMkvFilename(s.filename, modal.baseStem),
      })),
      merge_kept_segments: mergeKept,
      merged_output_filename: mergeKept
        ? ensureMkvFilename(modal.mergedOutputFilename, `${modal.baseStem} - Trimmed`)
        : null,
      chapter_split_numbers:
        Array.isArray(modal.chapterSplitNumbers) && modal.chapterSplitNumbers.length === cuts.length
          ? modal.chapterSplitNumbers
          : null,
      split_all_chapters: Boolean(modal.splitAllChapters),
    };
  }

  function formatSegmentDurationLabel(startMs, endMs, totalDurationMs) {
    const s = Math.max(0, Math.round(Number(startMs || 0)));
    const e =
      endMs !== null && endMs !== undefined
        ? Math.round(Number(endMs))
        : Math.max(s, Math.round(Number(totalDurationMs || 0)));
    const diffSec = Math.max(0, Math.round((e - s) / UNITS.MS_PER_SEC));
    const h = Math.floor(diffSec / UNITS.SEC_PER_HOUR);
    const m = Math.floor((diffSec % UNITS.SEC_PER_HOUR) / UNITS.SEC_PER_MIN);
    const sec = diffSec % UNITS.SEC_PER_MIN;
    if (h > 0) return `${h}h ${m}m ${sec}s`;
    if (m > 0) return `${m}m ${sec}s`;
    return `${sec}s`;
  }

  global.MKVForgeSplitJoin = Object.freeze({
    stripMediaExtension,
    sanitizeFilenameStem,
    ensureMkvFilename,
    normalizeCutPoints,
    buildSegmentsFromCuts,
    computeMergedDefaultFilename,
    naturalSortJoinFiles,
    suggestJoinedFilename,
    estimateSizeSplitCount,
    isSizeTargetExceedingFile,
    appendStemCollisionSuffix,
    appendCollisionSuffix,
    buildSplitPayload,
    formatSegmentDurationLabel,
  });
})(window);
