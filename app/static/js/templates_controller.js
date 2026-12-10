/* Controller mixin for standalone Settings -> Templates manager & stacked Template Editor modal. */

(function attachTemplatesController(global) {
  const C = global.MKVForgeConstants;
  const Api = global.MKVForgeApi;
  const Batch = global.MKVForgeBatch;

  const CODEC_LABELS = Object.freeze({
    eac3: "E-AC-3",
    ac3: "AC-3",
    aac: "AAC",
    opus: "Opus",
    flac: "FLAC",
  });
  const MAX_INLINE_LANG_CODES = 3;

  function _parseLangCodes(rawText) {
    const seen = new Set();
    const result = [];
    for (const part of String(rawText || "").split(/[,\s]+/)) {
      const code = part.trim().toLowerCase();
      if (code.length >= 2 && !seen.has(code)) {
        seen.add(code);
        result.push(code);
      }
    }
    return result;
  }

  function _formatLangChip(prefix, langs, fallbackLang) {
    const clean = Array.isArray(langs) ? langs.filter(Boolean) : [];
    if (clean.length > 0) {
      const shown = clean.slice(0, MAX_INLINE_LANG_CODES).join(", ");
      const extra = clean.length > MAX_INLINE_LANG_CODES
        ? ` +${clean.length - MAX_INLINE_LANG_CODES}`
        : "";
      return {
        label: `${prefix}: ${shown}${extra}`,
        title: `${prefix}: ${clean.join(", ")}`,
        tone: "info",
      };
    }
    const fb = String(fallbackLang || "").trim();
    return {
      label: fb ? `${prefix}: ${fb}` : `Preferred ${prefix.toLowerCase()} only`,
      title: fb ? `Keep ${fb} ${prefix.toLowerCase()} tracks only` : `Keep preferred ${prefix.toLowerCase()} tracks only`,
      tone: "info",
    };
  }

  function _formatOutputModeLabel(mode, dest) {
    if (mode === C.EDITOR.OUTPUT_SAVE_AS) {
      return dest ? `Save to ${dest}` : "Save to folder";
    }
    if (mode === C.EDITOR.OUTPUT_KEEP_BOTH) {
      return "Keep both (.remux.mkv)";
    }
    return "Replace in place";
  }

  function buildTemplateSummaryChips(rule, options = {}) {
    if (!rule || typeof rule !== "object") return [];
    const includeOutput = options.includeOutput !== false;
    const chips = [];
    const audio = rule.audio && typeof rule.audio === "object" ? rule.audio : {};
    const container = rule.container && typeof rule.container === "object" ? rule.container : {};
    const tf = rule.track_filter && typeof rule.track_filter === "object" ? rule.track_filter : {};
    const rename = rule.rename && typeof rule.rename === "object" ? rule.rename : {};

    // 1. Audio conversion summary
    if (audio.enabled) {
      const codecKey = String(audio.target_codec || C.EDITOR.CODEC_EAC3).toLowerCase();
      const codecLabel = CODEC_LABELS[codecKey] || codecKey.toUpperCase();
      const bitratePart =
        codecKey !== C.EDITOR.CODEC_FLAC && audio.bitrate
          ? ` ${audio.bitrate}`
          : "";
      const verb = audio.drop_source_track ? "Replace →" : "Add";
      const srcMode = String(audio.source_language_mode || C.BATCH.AUDIO_LANG_MODE_PREFERRED);
      const srcNote =
        srcMode === C.BATCH.AUDIO_LANG_MODE_CUSTOM && audio.custom_source_language
          ? ` (${String(audio.custom_source_language).trim()})`
          : srcMode === C.BATCH.AUDIO_LANG_MODE_FIRST
            ? " (1st track)"
            : "";
      chips.push({
        label: `${verb} ${codecLabel}${bitratePart}${srcNote}`,
        title: audio.drop_source_track
          ? `Convert to ${codecLabel}${bitratePart}${srcNote} and drop source track`
          : `Add ${codecLabel}${bitratePart}${srcNote} audio track`,
        tone: "info",
      });
    }

    // 2. Track & language filtering summary
    if (tf.keep_audio_mode === C.BATCH.KEEP_TRACKS_PREFERRED) {
      chips.push(_formatLangChip("Audio", tf.keep_audio_languages, tf.preferred_language));
    }
    if (tf.keep_subtitle_mode === C.BATCH.KEEP_SUBS_NONE) {
      chips.push({
        label: "Remove subs",
        title: "Remove all subtitle tracks",
        tone: "default",
      });
    } else if (tf.keep_subtitle_mode === C.BATCH.KEEP_TRACKS_PREFERRED) {
      chips.push(_formatLangChip("Subs", tf.keep_subtitle_languages, tf.preferred_language));
    }
    if (tf.retag_und_audio_to_preferred) {
      const targetLang =
        String(tf.retag_und_target_language || tf.preferred_language || C.EDITOR.DEFAULT_PREFERRED_LANGUAGE).trim();
      chips.push({
        label: `Retag und → ${targetLang}`,
        title: `Retag untagged (und) audio tracks to ${targetLang}`,
        tone: "default",
      });
    }
    if (tf.convert_styled_subs_to_srt && tf.keep_subtitle_mode !== C.BATCH.KEEP_SUBS_NONE) {
      chips.push({
        label: "Subs → SRT",
        title: "Convert styled ASS/SSA subtitles to SRT",
        tone: "default",
      });
    }

    // 3. Container & metadata cleanup summary (explicit human-readable labels, never opaque counts)
    if (container.title_action === C.BATCH.TITLE_ACTION_CLEAR) {
      chips.push({ label: "Clear title", title: "Clear container title", tone: "default" });
    }
    if (container.strip_global_tags && container.strip_track_tags) {
      chips.push({ label: "Strip tags", title: "Strip global and track tags", tone: "default" });
    } else if (container.strip_global_tags) {
      chips.push({ label: "Strip global tags", title: "Strip global tags", tone: "default" });
    } else if (container.strip_track_tags) {
      chips.push({ label: "Strip track tags", title: "Strip track tags", tone: "default" });
    }
    if (container.strip_attachments) {
      chips.push({ label: "Strip attachments", title: "Strip embedded attachments", tone: "default" });
    }
    if (container.strip_chapters) {
      chips.push({ label: "Strip chapters", title: "Strip chapter markers", tone: "default" });
    }
    if (container.clear_track_names && !container.smart_fill_track_names) {
      chips.push({ label: "Clear track names", title: "Clear existing track name labels", tone: "default" });
    }
    if (container.smart_fill_track_names) {
      chips.push({ label: "Smart Fill names", title: "Auto-format track names", tone: "default" });
    }
    if (container.rebuild_container) {
      chips.push({ label: "Rebuild container", title: "Always remux container even if unchanged", tone: "default" });
    }

    // 4. Optional filename pattern
    const renamePattern = String(rename.pattern || "").trim();
    if (rename.enabled && renamePattern) {
      chips.push({
        label: "Rename pattern",
        title: `Rename output using pattern: ${renamePattern}`,
        tone: "default",
      });
    }

    if (chips.length === 0) {
      chips.push({
        label: "No track or metadata edits",
        title: "Copies streams without modifying audio, tracks, or metadata",
        tone: "default",
      });
    }

    // 5. Default output mode & destructive badge (omitted when Rule Editor overrides output)
    if (includeOutput) {
      const outLabel = _formatOutputModeLabel(rule.output_mode, rule.destination_folder);
      chips.push({ label: outLabel, title: `Default output: ${outLabel}`, tone: "default" });
      if (rule.output_mode === C.EDITOR.OUTPUT_SAVE_AS && rule.delete_original) {
        chips.push({
          label: "Deletes original",
          title: "Deletes source file after verified output commit",
          tone: "warn",
        });
      }
    }

    return chips;
  }

  function createMethods() {
    return {
      templateUsageRules(templateId) {
        const tid = Number(templateId);
        if (!tid) return [];
        const rules = (this.inboxState && this.inboxState.rules) || [];
        return rules.filter((r) => Number(r.template_id) === tid);
      },

      templateUsageCount(templateId) {
        return this.templateUsageRules(templateId).length;
      },

      templateUsageTooltip(templateId) {
        const names = this.templateUsageRules(templateId).map((r) => r.name);
        return names.length > 0
          ? `Used by: ${names.join(", ")} (click to manage in Automation)`
          : "";
      },

      openAutomationSettingsSection() {
        this.activeSettingsSection = C.SETTINGS_SECTIONS.AUTOMATION;
        this.mobileSettingsSection = C.SETTINGS_SECTIONS.AUTOMATION;
        if (typeof this.loadInboxRules === "function") {
          this.loadInboxRules();
        }
      },

      templateSummaryChips(tpl, options = {}) {
        if (!tpl || !tpl.rule) return [];
        return buildTemplateSummaryChips(tpl.rule, options);
      },

      openTemplateEditor(existingTemplate = null, options = {}) {
        const opts = options || {};
        const isDuplicate = Boolean(opts.duplicate && existingTemplate);
        const isEdit = Boolean(existingTemplate && !isDuplicate);
        const clonedRule =
          existingTemplate && existingTemplate.rule
            ? Batch.cloneBatchRule(existingTemplate.rule, this.userSettings)
            : Batch.createDefaultBatchRule(this.userSettings);

        const tf = clonedRule.track_filter || {};
        const keepAudioLangs = Array.isArray(tf.keep_audio_languages)
          ? tf.keep_audio_languages
          : [];
        const keepSubLangs = Array.isArray(tf.keep_subtitle_languages)
          ? tf.keep_subtitle_languages
          : [];

        const initialName = isEdit
          ? String(existingTemplate.name || "")
          : isDuplicate
            ? `${String(existingTemplate.name || "Template").trim()} (Copy)`
            : "";

        this.templateModal = {
          templateId: isEdit ? Number(existingTemplate.template_id) : null,
          name: initialName,
          description: existingTemplate ? String(existingTemplate.description || "") : "",
          rule: clonedRule,
          keepAudioLangsText: keepAudioLangs.join(", "),
          keepSubLangsText: keepSubLangs.join(", "),
          activeTab: C.BATCH.TAB_AUDIO,
          autoSelectInInboxRule: Boolean(opts.autoSelectInInboxRule),
          submitting: false,
          error: null,
        };
        this._scheduleMobileNavSync();
      },

      closeTemplateModal() {
        this.templateModal = null;
        this._scheduleMobileNavSync();
      },

      onTemplateCodecChange() {
        if (!this.templateModal || !this.templateModal.rule || !this.templateModal.rule.audio) {
          return;
        }
        if (Batch && typeof Batch.normalizeAudioRuleForTargetCodec === "function") {
          Batch.normalizeAudioRuleForTargetCodec(
            this.templateModal.rule.audio,
            this.userSettings
          );
        }
      },

      templateBitrateOptions() {
        if (!this.templateModal || !this.templateModal.rule || !this.templateModal.rule.audio) {
          return [];
        }
        if (Batch && typeof Batch.getBitrateOptionsForCodec === "function") {
          return Batch.getBitrateOptionsForCodec(this.templateModal.rule.audio.target_codec);
        }
        return [];
      },

      templateAudioApplyToOptions() {
        if (!this.templateModal || !this.templateModal.rule || !this.templateModal.rule.audio) {
          return [];
        }
        if (Batch && typeof Batch.getAudioApplyToOptions === "function") {
          return Batch.getAudioApplyToOptions(this.templateModal.rule.audio.target_codec);
        }
        return [];
      },

      templateAudioSupportsDolbySkip() {
        if (!this.templateModal || !this.templateModal.rule || !this.templateModal.rule.audio) {
          return false;
        }
        const codec = String(this.templateModal.rule.audio.target_codec || "").toLowerCase();
        return codec === C.EDITOR.CODEC_EAC3 || codec === C.EDITOR.CODEC_AC3;
      },

      async openTemplateDestinationFolderPicker() {
        if (!this.templateModal || !this.templateModal.rule) return;
        await this._openFolderPickerWithConfig({
          purpose: "template_dest",
          initialPath:
            this.templateModal.rule.destination_folder || C.FOLDER_TREE.ROOT_PATH,
          title: "Choose Template Destination Folder",
          confirmLabel: "Select Folder",
        });
      },

      templateCanSave() {
        const modal = this.templateModal;
        if (!modal || modal.submitting) return false;
        if (!String(modal.name || "").trim()) return false;
        const rule = modal.rule || {};
        if (
          rule.output_mode === C.EDITOR.OUTPUT_SAVE_AS &&
          !String(rule.destination_folder || "").trim()
        ) {
          return false;
        }
        return true;
      },

      async saveTemplate() {
        const modal = this.templateModal;
        if (!modal || !this.templateCanSave()) return;
        const rule = Batch.cloneBatchRule(modal.rule, this.userSettings);
        if (rule.audio) {
          if (Batch && typeof Batch.normalizeAudioRuleForTargetCodec === "function") {
            Batch.normalizeAudioRuleForTargetCodec(rule.audio, this.userSettings);
          }
          const cleanCustomSrc = String(rule.audio.custom_source_language || "")
            .trim()
            .toLowerCase();
          rule.audio.custom_source_language =
            cleanCustomSrc.length >= 2
              ? cleanCustomSrc
              : C.EDITOR.DEFAULT_PREFERRED_LANGUAGE || "eng";
        }
        if (rule.track_filter) {
          rule.track_filter.keep_audio_languages = _parseLangCodes(
            modal.keepAudioLangsText
          );
          rule.track_filter.keep_subtitle_languages = _parseLangCodes(
            modal.keepSubLangsText
          );
          const cleanRetag = String(rule.track_filter.retag_und_target_language || "")
            .trim()
            .toLowerCase();
          rule.track_filter.retag_und_target_language =
            cleanRetag.length >= 2 ? cleanRetag : C.EDITOR.DEFAULT_LANGUAGE || "und";
        }
        if (rule.output_mode !== C.EDITOR.OUTPUT_SAVE_AS) {
          rule.destination_folder = null;
          rule.delete_original = false;
        }

        const payload = {
          name: String(modal.name || "").trim(),
          description: String(modal.description || "").trim(),
          rule,
        };
        const isEdit = modal.templateId !== null;
        const shouldAutoSelect = Boolean(modal.autoSelectInInboxRule);

        modal.submitting = true;
        modal.error = null;
        try {
          const saved = isEdit
            ? await Api.updateTemplate(modal.templateId, payload)
            : await Api.createTemplate(payload);
          await this.loadBatchTemplates();
          if (typeof this.loadInboxRules === "function") {
            await this.loadInboxRules();
          }
          // Guardrail #1: Auto-select newly created template in stacked Automation Rule Editor
          if (shouldAutoSelect && this.inboxRuleModal && saved && saved.template_id) {
            this.inboxRuleModal.templateId = Number(saved.template_id);
          }
          this.closeTemplateModal();
          this.showToast(
            isEdit
              ? `Updated template "${payload.name}".`
              : `Created template "${payload.name}".`,
            "success"
          );
        } catch (err) {
          if (this.templateModal) {
            this.templateModal.error =
              (err && err.message) || "Failed to save template.";
          }
        } finally {
          if (this.templateModal) {
            this.templateModal.submitting = false;
          }
        }
      },

      requestDeleteTemplate(tpl) {
        if (!tpl || !tpl.template_id) return;
        const attachedRules = this.templateUsageRules(tpl.template_id);
        this.templateDeleteModal = {
          templateId: Number(tpl.template_id),
          name: String(tpl.name || ""),
          attachedRuleNames: attachedRules.map((r) => r.name),
          submitting: false,
          error: null,
        };
        this._scheduleMobileNavSync();
      },

      closeTemplateDeleteModal() {
        this.templateDeleteModal = null;
        this._scheduleMobileNavSync();
      },

      async confirmDeleteTemplate() {
        const modal = this.templateDeleteModal;
        if (!modal || modal.submitting) return;
        modal.submitting = true;
        modal.error = null;
        try {
          await Api.deleteTemplate(modal.templateId);
          const name = modal.name;
          this.closeTemplateDeleteModal();
          await this.loadBatchTemplates();
          this.showToast(`Deleted template "${name}".`, "info");
        } catch (err) {
          if (this.templateDeleteModal) {
            this.templateDeleteModal.error =
              (err && err.message) || "Failed to delete template.";
            this.templateDeleteModal.submitting = false;
          }
        }
      },
    };
  }

  global.MKVForgeTemplatesController = Object.freeze({
    buildTemplateSummaryChips,
    createMethods,
  });
})(window);
