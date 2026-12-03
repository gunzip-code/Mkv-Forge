/* Controller mixin for Watch-Folder Auto-Processing (Inbox Rules). */

(function attachInboxController(global) {
  const C = global.MKVForgeConstants;
  const Api = global.MKVForgeApi;

  function _normalizeDisplayFolder(rawPath) {
    const cleaned = String(rawPath || "").trim().replace(/\\/g, "/");
    const segs = cleaned
      .split("/")
      .map((s) => s.trim())
      .filter((s) => s && s !== ".");
    return segs.length === 0 ? "/" : `/${segs.join("/")}`;
  }

  function _parseGlobList(rawText) {
    return String(rawText || "")
      .split(/[,\n]/)
      .map((s) => s.trim())
      .filter(Boolean);
  }

  function createMethods() {
    return {
      async loadInboxRules() {
        if (!this.inboxState) return;
        this.inboxState.loading = true;
        this.inboxState.error = null;
        try {
          const data = await Api.getInboxRules();
          this.inboxState.rules = Array.isArray(data && data.rules) ? data.rules : [];
          this.inboxState.watchMode = (data && data.watch_mode) || "watch";
          this.inboxState.watcherActive = Boolean(data && data.watcher_active);
          this.inboxState.loaded = true;
        } catch (err) {
          this.inboxState.error = (err && err.message) || "Failed to load automation rules.";
        } finally {
          this.inboxState.loading = false;
        }
      },

      inboxRuleForFolder(rawFolder) {
        const rules = (this.inboxState && this.inboxState.rules) || [];
        if (rules.length === 0) return null;
        const target = _normalizeDisplayFolder(rawFolder);
        if (target === "/") return null;

        let exact = null;
        let bestInherited = null;
        let bestDepth = -1;
        for (const r of rules) {
          const rf = _normalizeDisplayFolder(r.folder_path);
          if (rf === target) {
            exact = r;
            break;
          }
          if (r.include_subfolders && target.startsWith(`${rf}/`)) {
            if (rf.length > bestDepth) {
              bestDepth = rf.length;
              bestInherited = r;
            }
          }
        }
        if (exact) return { rule: exact, inherited: false };
        if (bestInherited) return { rule: bestInherited, inherited: true };
        return null;
      },

      inboxActiveFolderRule() {
        if (!this.isDirView) return null;
        return this.inboxRuleForFolder(this.currentDir || C.FOLDER_TREE.ROOT_PATH);
      },

      inboxAvailableTemplates() {
        return (this.batchTemplates || []).filter(
          (t) => t && Number(t.template_id) > 0
        );
      },

      async openInboxAutomationSettings() {
        if (typeof this.openSettings === "function") {
          this.openSettings(C.SETTINGS_SECTIONS.AUTOMATION);
        } else {
          this.activeSettingsSection = C.SETTINGS_SECTIONS.AUTOMATION;
          this.mobileSettingsSection = C.SETTINGS_SECTIONS.AUTOMATION;
        }
        await Promise.all([
          this.loadInboxRules(),
          typeof this.loadBatchTemplates === "function"
            ? this.loadBatchTemplates()
            : Promise.resolve(),
        ]);
      },

      async openInboxRuleEditor(existingRule = null, initialFolder = null) {
        if (typeof this.loadBatchTemplates === "function") {
          await this.loadBatchTemplates();
        }
        const templates = this.inboxAvailableTemplates();
        const defaultTemplateId = existingRule
          ? Number(existingRule.template_id)
          : templates.length > 0
            ? Number(templates[0].template_id)
            : "";

        const folder = existingRule
          ? _normalizeDisplayFolder(existingRule.folder_path)
          : initialFolder
            ? _normalizeDisplayFolder(initialFolder)
            : "";
        const suggestedName = existingRule
          ? String(existingRule.name || "")
          : folder && folder !== "/"
            ? `${folder.split("/").pop()} Auto`
            : "";

        const exts = existingRule && Array.isArray(existingRule.include_extensions)
          ? existingRule.include_extensions
          : [...C.INBOX.DEFAULT_EXTENSIONS];
        const globs = existingRule && Array.isArray(existingRule.exclude_globs)
          ? existingRule.exclude_globs
          : [...C.INBOX.DEFAULT_EXCLUDE_GLOBS];

        this.inboxRuleModal = {
          id: existingRule ? Number(existingRule.id) : null,
          name: suggestedName,
          folderPath: folder === "/" ? "" : folder,
          includeSubfolders: existingRule ? Boolean(existingRule.include_subfolders) : false,
          templateId: defaultTemplateId,
          enabled: existingRule ? Boolean(existingRule.enabled) : true,
          minSettleSec: existingRule
            ? Number(existingRule.min_settle_sec ?? C.INBOX.DEFAULT_SETTLE_SEC)
            : C.INBOX.DEFAULT_SETTLE_SEC,
          minFileSizeMb: existingRule
            ? Number(existingRule.min_file_size_mb ?? C.INBOX.DEFAULT_MIN_SIZE_MB)
            : C.INBOX.DEFAULT_MIN_SIZE_MB,
          includeMkv: exts.includes("mkv"),
          includeMp4: exts.includes("mp4"),
          excludeGlobsText: globs.join(", "),
          collisionPolicy: existingRule
            ? String(existingRule.collision_policy || C.INBOX.COLLISION_SKIP)
            : C.INBOX.COLLISION_SKIP,
          outputModeOverride:
            existingRule && existingRule.output_mode_override
              ? String(existingRule.output_mode_override)
              : C.INBOX.OUTPUT_MODE_INHERIT,
          destinationFolderOverride:
            existingRule && existingRule.destination_folder_override
              ? _normalizeDisplayFolder(existingRule.destination_folder_override)
              : "",
          deleteOriginalOverride: Boolean(
            existingRule && existingRule.delete_original_override
          ),
          advancedOpen: Boolean(existingRule),
          submitting: false,
          error: null,
        };
        this._scheduleMobileNavSync();
      },

      async openInboxRuleEditorForFolder(rawFolder) {
        const folder = _normalizeDisplayFolder(rawFolder);
        if (folder === "/") {
          this.showToast(
            "Choose a dedicated subfolder (like /downloads) instead of the storage root.",
            "error"
          );
          return;
        }
        if (!this.inboxState.loaded) {
          await this.loadInboxRules();
        }
        const existing = (this.inboxState.rules || []).find(
          (r) => _normalizeDisplayFolder(r.folder_path) === folder
        );
        await this.openInboxRuleEditor(existing || null, folder);
      },

      closeInboxRuleModal() {
        this.inboxRuleModal = null;
        this._scheduleMobileNavSync();
      },

      selectedInboxTemplate() {
        const modal = this.inboxRuleModal;
        if (!modal || !modal.templateId) return null;
        const tid = Number(modal.templateId);
        return (
          (this.batchTemplates || []).find((t) => Number(t.template_id) === tid) || null
        );
      },

      openTemplatesSettingsSection() {
        this.activeSettingsSection = C.SETTINGS_SECTIONS.TEMPLATES;
        this.mobileSettingsSection = C.SETTINGS_SECTIONS.TEMPLATES;
        if (typeof this.loadBatchTemplates === "function") {
          this.loadBatchTemplates();
        }
      },

      inboxRuleDraftEffectiveSummary() {
        const modal = this.inboxRuleModal;
        if (!modal) {
          return { label: "Replace in place", deleteOriginal: false, isOverride: false };
        }
        const rawMode = String(modal.outputModeOverride || C.INBOX.OUTPUT_MODE_INHERIT);
        if (rawMode !== C.INBOX.OUTPUT_MODE_INHERIT) {
          if (rawMode === C.EDITOR.OUTPUT_SAVE_AS) {
            const dest = String(modal.destinationFolderOverride || "").trim();
            return {
              label: dest ? `Save to ${dest}` : "Save to folder (choose destination)",
              deleteOriginal: Boolean(modal.deleteOriginalOverride),
              isOverride: true,
            };
          }
          if (rawMode === C.EDITOR.OUTPUT_KEEP_BOTH) {
            return { label: "Keep both (.remux.mkv)", deleteOriginal: false, isOverride: true };
          }
          return { label: "Replace in place", deleteOriginal: false, isOverride: true };
        }
        const tpl = this.selectedInboxTemplate();
        const rule = tpl && tpl.rule ? tpl.rule : {};
        const mode = String(rule.output_mode || C.EDITOR.OUTPUT_REPLACE);
        if (mode === C.EDITOR.OUTPUT_SAVE_AS) {
          const dest = rule.destination_folder || null;
          return {
            label: dest ? `Save to ${dest} (from template)` : "Save to folder (from template)",
            deleteOriginal: Boolean(rule.delete_original),
            isOverride: false,
          };
        }
        if (mode === C.EDITOR.OUTPUT_KEEP_BOTH) {
          return {
            label: "Keep both (.remux.mkv) (from template)",
            deleteOriginal: false,
            isOverride: false,
          };
        }
        return {
          label: "Replace in place (from template)",
          deleteOriginal: false,
          isOverride: false,
        };
      },

      inboxRuleEffectiveSummary(rule) {
        if (!rule) {
          return {
            mode: C.EDITOR.OUTPUT_REPLACE,
            dest: null,
            deleteOriginal: false,
            isOverride: false,
            label: "Replace in place",
          };
        }
        const isOverride = Boolean(rule.output_mode_override);
        const mode = String(
          rule.effective_output_mode ||
            rule.output_mode_override ||
            rule.template_output_mode ||
            C.EDITOR.OUTPUT_REPLACE
        );
        const dest =
          mode === C.EDITOR.OUTPUT_SAVE_AS
            ? rule.effective_destination_folder ||
              rule.destination_folder_override ||
              rule.template_destination_folder ||
              null
            : null;
        const deleteOriginal =
          mode === C.EDITOR.OUTPUT_SAVE_AS &&
          Boolean(
            rule.effective_delete_original !== undefined
              ? rule.effective_delete_original
              : isOverride
                ? rule.delete_original_override
                : rule.template_delete_original
          );
        let label = "Replace in place";
        if (mode === C.EDITOR.OUTPUT_SAVE_AS) {
          label = dest ? `→ ${dest}` : "Save to folder";
        } else if (mode === C.EDITOR.OUTPUT_KEEP_BOTH) {
          label = "Keep both (.remux.mkv)";
        }
        return { mode, dest, deleteOriginal, isOverride, label };
      },

      inboxRuleCanSave() {
        const modal = this.inboxRuleModal;
        if (!modal || modal.submitting) return false;
        if (!String(modal.name || "").trim()) return false;
        const normFolder = _normalizeDisplayFolder(modal.folderPath);
        if (!normFolder || normFolder === "/") return false;
        if (!Number(modal.templateId)) return false;
        if (!modal.includeMkv && !modal.includeMp4) return false;
        if (
          modal.outputModeOverride === C.EDITOR.OUTPUT_SAVE_AS &&
          !String(modal.destinationFolderOverride || "").trim()
        ) {
          return false;
        }
        return true;
      },

      async saveInboxRule() {
        const modal = this.inboxRuleModal;
        if (!modal || !this.inboxRuleCanSave()) return;
        const normFolder = _normalizeDisplayFolder(modal.folderPath);
        if (normFolder === "/") {
          modal.error = "Storage root '/' cannot be watched; select a dedicated subfolder.";
          return;
        }
        const exts = [];
        if (modal.includeMkv) exts.push("mkv");
        if (modal.includeMp4) exts.push("mp4");

        const rawOverrideMode = String(
          modal.outputModeOverride || C.INBOX.OUTPUT_MODE_INHERIT
        );
        const isInherit = rawOverrideMode === C.INBOX.OUTPUT_MODE_INHERIT;
        const isSaveAsOverride = rawOverrideMode === C.EDITOR.OUTPUT_SAVE_AS;

        const payload = {
          name: String(modal.name || "").trim(),
          folder_path: normFolder,
          include_subfolders: Boolean(modal.includeSubfolders),
          template_id: Number(modal.templateId),
          enabled: Boolean(modal.enabled),
          min_settle_sec: Math.max(
            C.INBOX.MIN_SETTLE_SEC,
            Math.min(C.INBOX.MAX_SETTLE_SEC, Math.round(Number(modal.minSettleSec) || 0))
          ),
          min_file_size_mb: Math.max(0, Math.round(Number(modal.minFileSizeMb) || 0)),
          include_extensions: exts,
          exclude_globs: _parseGlobList(modal.excludeGlobsText),
          collision_policy: modal.collisionPolicy || C.INBOX.COLLISION_SKIP,
          output_mode_override: isInherit ? null : rawOverrideMode,
          destination_folder_override: isSaveAsOverride
            ? _normalizeDisplayFolder(modal.destinationFolderOverride)
            : null,
          delete_original_override: isSaveAsOverride
            ? Boolean(modal.deleteOriginalOverride)
            : null,
        };

        modal.submitting = true;
        modal.error = null;
        try {
          if (modal.id !== null) {
            await Api.updateInboxRule(modal.id, payload);
            this.showToast(`Updated rule "${payload.name}".`, "success");
          } else {
            await Api.createInboxRule(payload);
            this.showToast(
              `Rule "${payload.name}" is now active for ${payload.folder_path}.`,
              "success"
            );
          }
          this.closeInboxRuleModal();
          await this.loadInboxRules();
        } catch (err) {
          if (this.inboxRuleModal) {
            this.inboxRuleModal.error = (err && err.message) || "Failed to save rule.";
          }
        } finally {
          if (this.inboxRuleModal) {
            this.inboxRuleModal.submitting = false;
          }
        }
      },

      async toggleInboxRuleEnabled(rule) {
        if (!rule || !rule.id) return;
        const nextEnabled = !Boolean(rule.enabled);
        try {
          const updated = await Api.toggleInboxRule(rule.id, nextEnabled);
          this.inboxState.rules = (this.inboxState.rules || []).map((r) =>
            Number(r.id) === Number(rule.id) ? updated : r
          );
          if (
            this.inboxRunsModal &&
            this.inboxRunsModal.rule &&
            Number(this.inboxRunsModal.rule.id) === Number(rule.id)
          ) {
            this.inboxRunsModal.rule = updated;
          }
          this.showToast(
            nextEnabled
              ? `Resumed rule "${updated.name}".`
              : `Paused rule "${updated.name}".`,
            "info"
          );
        } catch (err) {
          this.showToast((err && err.message) || "Failed to update rule state.", "error");
        }
      },

      requestDeleteInboxRule(rule) {
        if (!rule || !rule.id) return;
        this.inboxDeleteModal = {
          id: Number(rule.id),
          name: String(rule.name || ""),
          folderPath: String(rule.folder_path || ""),
          submitting: false,
        };
        this._scheduleMobileNavSync();
      },

      closeInboxDeleteModal() {
        this.inboxDeleteModal = null;
        this._scheduleMobileNavSync();
      },

      async confirmDeleteInboxRule() {
        const modal = this.inboxDeleteModal;
        if (!modal || modal.submitting) return;
        modal.submitting = true;
        try {
          await Api.deleteInboxRule(modal.id);
          const name = modal.name;
          this.closeInboxDeleteModal();
          this.showToast(`Deleted rule "${name}".`, "info");
          await this.loadInboxRules();
        } catch (err) {
          this.showToast((err && err.message) || "Failed to delete rule.", "error");
          if (this.inboxDeleteModal) {
            this.inboxDeleteModal.submitting = false;
          }
        }
      },

      async openInboxRuleDryRun(rule) {
        if (!rule || !rule.id) return;
        this.inboxDryRunModal = {
          rule,
          loading: true,
          running: false,
          error: null,
          data: null,
        };
        this._scheduleMobileNavSync();
        try {
          const data = await Api.dryRunInboxRule(rule.id);
          if (this.inboxDryRunModal && Number(this.inboxDryRunModal.rule.id) === Number(rule.id)) {
            this.inboxDryRunModal.data = data;
          }
        } catch (err) {
          if (this.inboxDryRunModal) {
            this.inboxDryRunModal.error = (err && err.message) || "Dry-run preview failed.";
          }
        } finally {
          if (this.inboxDryRunModal) {
            this.inboxDryRunModal.loading = false;
          }
        }
      },

      closeInboxDryRunModal() {
        this.inboxDryRunModal = null;
        this._scheduleMobileNavSync();
      },

      async executeInboxRuleRunNow(ruleId) {
        const modal = this.inboxDryRunModal;
        if (modal) modal.running = true;
        if (this.inboxState) this.inboxState.runningRuleId = Number(ruleId);
        try {
          const res = await Api.runInboxRuleNow(ruleId, []);
          this.closeInboxDryRunModal();
          await this.loadInboxRules();
          if (
            this.inboxRunsModal &&
            this.inboxRunsModal.rule &&
            Number(this.inboxRunsModal.rule.id) === Number(ruleId)
          ) {
            const refreshedRule =
              (this.inboxState.rules || []).find((r) => Number(r.id) === Number(ruleId)) ||
              this.inboxRunsModal.rule;
            await this.openInboxRuleRunsModal(refreshedRule);
          }
          if (res.enqueued_count > 0) {
            this.showToast(
              `Queued ${res.enqueued_count} ${res.enqueued_count === 1 ? "file" : "files"} from automation rule.`,
              "success"
            );
            await this.loadJobs();
            this.openJobsDrawer();
          } else {
            this.showToast(
              `No actionable files queued (${res.skipped_count} skipped, ${res.conflict_count} conflicts).`,
              "info"
            );
          }
        } catch (err) {
          if (this.inboxDryRunModal) {
            this.inboxDryRunModal.error = (err && err.message) || "Failed to run rule.";
          } else {
            this.showToast((err && err.message) || "Failed to run rule.", "error");
          }
        } finally {
          if (this.inboxDryRunModal) {
            this.inboxDryRunModal.running = false;
          }
          if (this.inboxState) this.inboxState.runningRuleId = null;
        }
      },

      async openInboxRuleRunsModal(rule) {
        if (!rule || !rule.id) return;
        this.inboxRunsModal = {
          rule,
          loading: true,
          error: null,
          runs: [],
        };
        this._scheduleMobileNavSync();
        try {
          const data = await Api.getInboxRuleRuns(rule.id);
          if (this.inboxRunsModal && Number(this.inboxRunsModal.rule.id) === Number(rule.id)) {
            this.inboxRunsModal.runs = Array.isArray(data && data.runs) ? data.runs : [];
          }
        } catch (err) {
          if (this.inboxRunsModal) {
            this.inboxRunsModal.error = (err && err.message) || "Failed to load activity log.";
          }
        } finally {
          if (this.inboxRunsModal) {
            this.inboxRunsModal.loading = false;
          }
        }
      },

      closeInboxRunsModal() {
        this.inboxRunsModal = null;
        this._scheduleMobileNavSync();
      },

      inboxOutcomeBadgeClass(outcome) {
        switch (outcome) {
          case C.INBOX.OUTCOMES.QUEUED:
            return "ui-status ui-status-ok";
          case C.INBOX.OUTCOMES.CONFLICT:
            return "ui-status ui-status-warn";
          case C.INBOX.OUTCOMES.ERROR:
            return "ui-status ui-status-err";
          default:
            return "ui-tag";
        }
      },

      inboxOutcomeLabel(outcome) {
        switch (outcome) {
          case C.INBOX.OUTCOMES.QUEUED:
            return "Queued";
          case C.INBOX.OUTCOMES.SKIPPED:
            return "Skipped";
          case C.INBOX.OUTCOMES.CONFLICT:
            return "Conflict";
          case C.INBOX.OUTCOMES.IGNORED_FILTER:
            return "Filtered";
          case C.INBOX.OUTCOMES.ERROR:
            return "Error";
          default:
            return String(outcome || "—");
        }
      },

      async openInboxFolderPicker() {
        if (!this.inboxRuleModal) return;
        await this._openFolderPickerWithConfig({
          purpose: "inbox_folder",
          initialPath: this.inboxRuleModal.folderPath || C.FOLDER_TREE.ROOT_PATH,
          title: "Choose Watch Folder",
          confirmLabel: "Select Folder",
        });
      },

      async openInboxDestinationFolderPicker() {
        if (!this.inboxRuleModal) return;
        await this._openFolderPickerWithConfig({
          purpose: "inbox_dest",
          initialPath:
            this.inboxRuleModal.destinationFolderOverride ||
            C.FOLDER_TREE.ROOT_PATH,
          title: "Choose Output Destination Folder",
          confirmLabel: "Select Folder",
        });
      },

      openNewTemplateFromInboxRule() {
        if (typeof this.openTemplateEditor === "function") {
          this.openTemplateEditor(null, { autoSelectInInboxRule: true });
        }
      },

      editSelectedTemplateFromInboxRule() {
        const tpl = this.selectedInboxTemplate();
        if (tpl && typeof this.openTemplateEditor === "function") {
          this.openTemplateEditor(tpl, { autoSelectInInboxRule: true });
        }
      },
    };
  }

  global.MKVForgeInboxController = Object.freeze({
    createMethods,
  });
})(window);
