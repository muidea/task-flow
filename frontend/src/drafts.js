/**
 * TaskFlow v2.3 — Draft Inbox, Automatic Triage, Merge, Dispatch Handover & Webhook UI Module.
 */

const DOMAIN_META = {
  WORK: { label: '工作', cls: 'bg-indigo-50 text-indigo-700 border-indigo-200' },
  LIFE: { label: '生活', cls: 'bg-emerald-50 text-emerald-700 border-emerald-200' },
  PERSONAL: { label: '个人', cls: 'bg-cyan-50 text-cyan-700 border-cyan-200' },
  OTHER: { label: '其他', cls: 'bg-slate-100 text-slate-700 border-slate-200' },
};

const KIND_META = {
  IDEA: { label: '想法', cls: 'bg-violet-50 text-violet-700 border-violet-200' },
  ISSUE: { label: '问题', cls: 'bg-rose-50 text-rose-700 border-rose-200' },
  TODO: { label: '待办', cls: 'bg-amber-50 text-amber-700 border-amber-200' },
  NOTE: { label: '备忘', cls: 'bg-slate-100 text-slate-700 border-slate-200' },
};

const STATUS_META = {
  CAPTURED: { label: '待整理', cls: 'bg-amber-50 text-amber-700 border-amber-200' },
  TRIAGED: { label: '已整理待确认', cls: 'bg-indigo-50 text-indigo-700 border-indigo-200' },
  DISPATCHED: { label: '已分派推进', cls: 'bg-emerald-50 text-emerald-700 border-emerald-200' },
  KEPT: { label: '备忘保留', cls: 'bg-cyan-50 text-cyan-700 border-cyan-200' },
  MERGED: { label: '已合并溯源', cls: 'bg-slate-100 text-slate-600 border-slate-200' },
  ARCHIVED: { label: '已归档', cls: 'bg-slate-100 text-slate-500 border-slate-200' },
};

const SOURCE_LABELS = {
  WEB_QUICK: '随手记',
  WEB_INBOX: '收件箱',
  WEBHOOK: 'Webhook',
  SHORTCUT: '快捷指令',
  MERGE: '多条合并',
};

export function initDraftsModule(ctx) {
  const {
    api,
    state,
    esc,
    toast,
    openModal,
    closeModal,
    copyTextWithFallback,
    refreshData,
    openWorkspaceFiles,
    openCreateWorkspacePrefill,
  } = ctx;

  const ds = {
    subTab: 'PENDING',
    domain: 'ALL',
    kind: 'ALL',
    workspace: 'ALL',
    search: '',
    entries: [],
    counts: { pending: 0, dispatched: 0, kept: 0, merged: 0, all: 0, with_attachments: 0, life_personal: 0 },
    selectedIds: new Set(),
    mergeTargetIds: [],
    activeDraft: null,
    detailTab: 'organized',
    dispatchDraft: null,
    dispatchTasks: [],
    triageSettings: null,
    ingestTokens: [],
    latestPlaintextToken: null,
    webhookExampleTab: 'curl-json',
    qcFiles: [],
    qcSubmitting: false,
    previewUrls: [],
    wsFilterSig: '',
    searchTimer: null,
  };

  function revokePreviewUrl() {
    for (const u of ds.previewUrls) {
      URL.revokeObjectURL(u);
    }
    ds.previewUrls = [];
  }

  function cleanupModal(id) {
    if (id === 'draft-att-preview-modal') {
      revokePreviewUrl();
    } else if (id === 'draft-webhook-drawer') {
      ds.latestPlaintextToken = null;
    } else if (id === 'draft-merge-modal') {
      ds.mergeTargetIds = [];
    }
  }

  function pruneSelectedIds() {
    const eligible = new Set(
      (ds.entries || [])
        .filter(d => d.status !== 'DISPATCHED' && d.status !== 'MERGED')
        .map(d => d.draft_id)
    );
    for (const id of Array.from(ds.selectedIds)) {
      if (!eligible.has(id)) ds.selectedIds.delete(id);
    }
  }

  function allWorkspaces() {
    return state.allWorkspaces?.length ? state.allWorkspaces : state.workspaces || [];
  }

  function updateBadges() {
    const pending = Number(ds.counts?.pending || 0);
    const navBadge = document.getElementById('nav-drafts-badge');
    if (navBadge) {
      navBadge.textContent = String(pending);
      navBadge.classList.toggle('hidden', pending === 0);
    }
    const mode = ds.triageSettings?.mode || 'RULES_ONLY';
    const modeLabelMap = {
      RULES_ONLY: '规则保底 (RULES_ONLY)',
      LLM_API: 'LLM API (共享资源)',
      ACP_AGENT: 'ACP Agent (只读沙箱)',
    };
    const pill = document.getElementById('draft-triage-mode-pill');
    if (pill) pill.textContent = `整理引擎：${modeLabelMap[mode] || mode}`;
    const qcLbl = document.getElementById('qc-engine-label');
    if (qcLbl) qcLbl.textContent = mode;
  }

  async function refreshDraftsBadge() {
    try {
      const onDraftsTab = state.activeTab === 'drafts';
      const query = onDraftsTab
        ? {
            status: ds.subTab,
            domain: ds.domain !== 'ALL' ? ds.domain : undefined,
            kind: ds.kind !== 'ALL' ? ds.kind : undefined,
            matched_workspace_id: ds.workspace !== 'ALL' ? ds.workspace : undefined,
            q: ds.search.trim() || undefined,
          }
        : { limit: 1 };
      const [resp, cfg] = await Promise.all([
        api.listDrafts(query),
        api.getDraftTriageSettings().catch(() => ds.triageSettings),
      ]);
      ds.counts = resp.counts || ds.counts;
      if (cfg) ds.triageSettings = cfg;
      updateBadges();
      if (onDraftsTab) {
        ds.entries = resp.entries || [];
        pruneSelectedIds();
        renderInbox();
      }
    } catch (_) {}
  }

  async function loadDraftsView() {
    try {
      const [resp, cfg] = await Promise.all([
        api.listDrafts({
          status: ds.subTab,
          domain: ds.domain !== 'ALL' ? ds.domain : undefined,
          kind: ds.kind !== 'ALL' ? ds.kind : undefined,
          matched_workspace_id: ds.workspace !== 'ALL' ? ds.workspace : undefined,
          q: ds.search.trim() || undefined,
        }),
        api.getDraftTriageSettings().catch(() => ds.triageSettings),
      ]);
      ds.entries = resp.entries || [];
      ds.counts = resp.counts || ds.counts;
      pruneSelectedIds();
      if (cfg) ds.triageSettings = cfg;
      updateBadges();
      renderInbox();
    } catch (err) {
      toast(`加载临时草案失败: ${err.message}`, true);
    }
  }

  function renderInbox() {
    const wsList = allWorkspaces();
    const wsFilter = document.getElementById('draft-filter-workspace');
    if (wsFilter) {
      const sig = wsList.map(w => `${w.workspace_id}:${w.name}`).join('|');
      const cur = ds.workspace || 'ALL';
      if (ds.wsFilterSig !== sig) {
        ds.wsFilterSig = sig;
        wsFilter.innerHTML =
          `<option value="ALL">全部匹配工作区</option>` +
          wsList.map(w => `<option value="${esc(w.workspace_id)}">${esc(w.name)}</option>`).join('') +
          `<option value="NONE">无匹配（备忘/生活）</option>`;
      }
      wsFilter.value = cur;
    }

    const c = ds.counts || {};
    const kpi = document.getElementById('draft-kpi-grid');
    if (kpi) {
      kpi.innerHTML = `
        <button type="button" data-draft-kpi="PENDING" class="bg-white p-4 rounded-2xl border border-slate-200 shadow-sm text-left hover:border-indigo-300 transition">
          <div class="text-xs text-slate-500 flex justify-between"><span>待整理 / 待确认</span><span>↗</span></div>
          <div class="text-2xl font-bold text-indigo-600 mt-1">${c.pending || 0}</div>
          <div class="text-[11px] text-slate-500 mt-1">等待核对并按需分派</div>
        </button>
        <button type="button" data-draft-kpi="DISPATCHED" class="bg-white p-4 rounded-2xl border border-slate-200 shadow-sm text-left hover:border-emerald-300 transition">
          <div class="text-xs text-slate-500 flex justify-between"><span>已正式分派推进</span><span>↗</span></div>
          <div class="text-2xl font-bold text-emerald-600 mt-1">${c.dispatched || 0}</div>
          <div class="text-[11px] text-slate-500 mt-1">已落地任务并交接附件</div>
        </button>
        <button type="button" data-draft-kpi="ALL" class="bg-white p-4 rounded-2xl border border-slate-200 shadow-sm text-left hover:border-blue-300 transition">
          <div class="text-xs text-slate-500 flex justify-between"><span>含附件草案数</span><span>📎</span></div>
          <div class="text-2xl font-bold text-blue-600 mt-1">${c.with_attachments || 0}</div>
          <div class="text-[11px] text-slate-500 mt-1">随手截图与日志文件</div>
        </button>
        <button type="button" data-draft-kpi="LIFE" class="bg-white p-4 rounded-2xl border border-slate-200 shadow-sm text-left hover:border-cyan-300 transition">
          <div class="text-xs text-slate-500 flex justify-between"><span>生活 / 个人备忘</span><span>★</span></div>
          <div class="text-2xl font-bold text-cyan-600 mt-1">${c.life_personal || 0}</div>
          <div class="text-[11px] text-slate-500 mt-1">独立备忘或快捷指令</div>
        </button>
      `;
    }

    const tabsEl = document.getElementById('draft-status-tabs');
    if (tabsEl) {
      const tabs = [
        ['PENDING', `待处理 (${c.pending || 0})`],
        ['DISPATCHED', `已分派推进 (${c.dispatched || 0})`],
        ['KEPT', `备忘 / 归档 (${c.kept || 0})`],
        ['MERGED', `已合并 (${c.merged || 0})`],
        ['ALL', `全部 (${c.all || 0})`],
      ];
      tabsEl.innerHTML = tabs
        .map(
          ([k, label]) =>
            `<button type="button" data-draft-subtab="${k}" class="seg-pill ${ds.subTab === k ? 'active' : 'text-slate-600'} px-3 py-1 rounded-lg font-semibold">${esc(label)}</button>`
        )
        .join('');
    }

    const selCount = ds.selectedIds.size;
    const batchBar = document.getElementById('draft-batch-bar');
    if (batchBar) {
      batchBar.classList.toggle('hidden', selCount === 0);
      const cntEl = document.getElementById('draft-batch-count');
      if (cntEl) cntEl.textContent = `已选 ${selCount} 条草案`;
      const mergeBtn = document.getElementById('draft-batch-merge-btn');
      if (mergeBtn) mergeBtn.disabled = selCount < 2;
    }

    const listEl = document.getElementById('draft-list');
    if (!listEl) return;
    if (!ds.entries.length) {
      listEl.innerHTML = `
        <div class="bg-white rounded-2xl border border-slate-200 shadow-sm p-10 text-center text-xs text-slate-500 space-y-2">
          <div class="text-sm font-bold text-slate-700">当前筛选下暂无临时草案</div>
          <p>点击顶栏「+ 随手记 (Alt+N)」随时记录想法或报错截图，或配置外部 Webhook / 快捷指令自动汇入。</p>
        </div>
      `;
      return;
    }

    listEl.innerHTML = ds.entries
      .map(d => {
        const isSel = ds.selectedIds.has(d.draft_id);
        const dm = DOMAIN_META[d.domain] || DOMAIN_META.OTHER;
        const km = KIND_META[d.kind] || KIND_META.NOTE;
        const sm = STATUS_META[d.status] || STATUS_META.CAPTURED;
        const matchedWs = d.matched_workspace_id
          ? wsList.find(w => w.workspace_id === d.matched_workspace_id)
          : null;
        const dispatchedWs = d.dispatched_workspace_id
          ? wsList.find(w => w.workspace_id === d.dispatched_workspace_id)
          : null;

        const attHtml = (d.attachments || []).length
          ? `<div class="flex flex-wrap gap-1.5 items-center">${d.attachments
              .map(
                a => `<button type="button" data-draft-act="preview-att" data-draft-id="${esc(d.draft_id)}" data-att-id="${esc(a.attachment_id)}" class="inline-flex items-center gap-1.5 px-2 py-1 rounded-lg border border-slate-200 bg-white hover:border-indigo-400 text-[11px]">
                  <span>${String(a.mime_type || '').startsWith('image/') ? '🖼' : '📄'}</span>
                  <span class="badge-mono">${esc(a.original_filename)}</span>
                  ${a.handover_status === 'HANDED_OVER' ? '<span class="px-1.5 py-0 rounded-full bg-emerald-50 text-emerald-700 border border-emerald-200 text-[10px]">已交接</span>' : ''}
                </button>`
              )
              .join('')}</div>`
          : '';

        let footerHtml = '';
        if (d.status === 'DISPATCHED') {
          footerHtml = `
            <div class="p-2.5 rounded-xl bg-emerald-50 border border-emerald-200 flex flex-wrap items-center justify-between gap-2">
              <div class="flex flex-wrap items-center gap-1.5">
                <span class="px-2 py-0.5 rounded-full bg-white border border-emerald-200 text-emerald-700 font-semibold">已分派 → ${esc(dispatchedWs?.name || d.dispatched_workspace_id || '--')}</span>
                ${d.dispatched_task_id ? `<code class="badge-mono px-1.5 py-0.5 rounded bg-white border border-emerald-200">${esc(d.dispatched_task_id)}</code>` : ''}
                ${d.dispatched_commit_sha ? `<code class="badge-mono px-1.5 py-0.5 rounded bg-white border border-emerald-200">${esc(d.dispatched_commit_sha.slice(0, 7))}</code>` : ''}
                ${d.dispatched_commit_sha ? `<span class="text-emerald-800 text-[11px]">交接目录 <code class="badge-mono">drafts/${esc(d.draft_id)}/</code></span>` : ''}
              </div>
              <div class="flex gap-1.5">
                <button type="button" data-draft-act="open-detail" data-draft-id="${esc(d.draft_id)}" class="px-2.5 py-1 rounded-lg border border-emerald-200 bg-white hover:bg-emerald-100 text-emerald-800 font-medium">查看详情</button>
                ${d.dispatched_workspace_id ? `<button type="button" data-draft-act="jump-ws-files" data-ws-id="${esc(d.dispatched_workspace_id)}" data-draft-id="${esc(d.draft_id)}" data-file-path="${d.dispatched_commit_sha ? esc(`drafts/${d.draft_id}/DRAFT.md`) : ''}" class="px-2.5 py-1 rounded-lg bg-emerald-600 hover:bg-emerald-700 text-white font-semibold">查看工作区文件 ↗</button>` : ''}
              </div>
            </div>
          `;
        } else if (d.status === 'MERGED' && d.merged_into_draft_id) {
          footerHtml = `
            <div class="p-2.5 rounded-xl bg-slate-50 border border-slate-200 flex flex-wrap items-center justify-between gap-2">
              <span class="text-slate-600">已合并入 <code class="badge-mono font-semibold text-slate-800">${esc(d.merged_into_draft_id)}</code></span>
              <button type="button" data-draft-act="open-detail" data-draft-id="${esc(d.merged_into_draft_id)}" class="px-2.5 py-1 rounded-lg border border-indigo-200 bg-indigo-50 text-indigo-700 font-semibold">查看合并后草案 →</button>
            </div>
          `;
        } else {
          const conf = d.match_confidence != null ? `${Math.round(d.match_confidence * 100)}%` : '';
          footerHtml = `
            <div class="p-2.5 rounded-xl bg-slate-50 border border-slate-200 flex flex-wrap items-center justify-between gap-2">
              <div class="flex flex-wrap items-center gap-1.5 min-w-0 flex-1">
                ${
                  matchedWs
                    ? `<span class="px-2 py-0.5 rounded-full bg-indigo-50 text-indigo-700 border border-indigo-200 font-semibold">推荐：${esc(matchedWs.name)} ${conf ? `(${conf})` : ''}</span>
                       <span class="px-1.5 py-0.5 rounded border border-slate-200 bg-white text-[10px] font-mono">${esc(matchedWs.status)}</span>
                       <span class="text-slate-600 truncate">${esc(d.match_reason || '')}</span>`
                    : `<span class="px-2 py-0.5 rounded-full bg-white border border-slate-200 text-slate-600">无匹配工作区</span>
                       <span class="text-slate-500 truncate">${esc(d.match_reason || '可保留备忘或手动选择工作区')}</span>`
                }
              </div>
              <div class="flex flex-wrap items-center gap-1.5">
                <button type="button" data-draft-act="open-detail" data-draft-id="${esc(d.draft_id)}" class="px-2.5 py-1 rounded-lg border border-slate-200 bg-white hover:bg-slate-100 font-medium">查看 / 编辑</button>
                <button type="button" data-draft-act="retriage" data-draft-id="${esc(d.draft_id)}" class="px-2.5 py-1 rounded-lg border border-slate-200 bg-white hover:bg-slate-100 font-medium">↻ 重整理</button>
                ${d.status !== 'KEPT' ? `<button type="button" data-draft-act="keep" data-draft-id="${esc(d.draft_id)}" class="px-2.5 py-1 rounded-lg border border-slate-200 bg-white hover:bg-slate-100 font-medium">保留备忘</button>` : ''}
                <button type="button" data-draft-act="open-dispatch" data-draft-id="${esc(d.draft_id)}" class="px-3 py-1 rounded-lg bg-indigo-600 hover:bg-indigo-700 text-white font-semibold">正式分派 →</button>
              </div>
            </div>
          `;
        }

        const mergeDisabled = d.status === 'MERGED' || d.status === 'DISPATCHED';
        return `
          <div class="bg-white rounded-2xl border ${isSel ? 'border-indigo-500 ring-1 ring-indigo-200' : 'border-slate-200'} shadow-sm p-4 space-y-2.5 text-xs">
            <div class="flex items-start justify-between gap-3">
              <div class="flex items-start gap-2.5 min-w-0 flex-1">
                <input type="checkbox" data-draft-select="${esc(d.draft_id)}" ${isSel ? 'checked' : ''} ${mergeDisabled ? 'disabled' : ''} class="mt-1 rounded border-slate-300 cursor-pointer" />
                <div class="min-w-0 flex-1 space-y-1">
                  <div class="flex flex-wrap items-center gap-1.5">
                    <code class="badge-mono text-[11px] text-slate-500">${esc(d.draft_id)}</code>
                    <span class="px-2 py-0.5 rounded-full border text-[10px] font-semibold ${sm.cls}">${sm.label}</span>
                    ${d.domain ? `<span class="px-2 py-0.5 rounded-full border text-[10px] font-semibold ${dm.cls}">${dm.label}</span>` : ''}
                    ${d.kind ? `<span class="px-2 py-0.5 rounded-full border text-[10px] font-semibold ${km.cls}">${km.label}</span>` : ''}
                    ${d.priority ? `<span class="px-2 py-0.5 rounded-full border text-[10px] font-semibold ${d.priority === 'P0' || d.priority === 'P1' ? 'bg-rose-50 text-rose-700 border-rose-200' : 'bg-slate-100 text-slate-700 border-slate-200'}">${esc(d.priority)}</span>` : ''}
                    <span class="px-2 py-0.5 rounded-full border border-slate-200 bg-slate-50 text-slate-600 text-[10px]">${esc(SOURCE_LABELS[d.source] || d.source)}</span>
                    ${d.triage_error ? `<span class="px-2 py-0.5 rounded-full border border-amber-200 bg-amber-50 text-amber-800 text-[10px]" title="${esc(d.triage_error)}">已降级 L1 规则</span>` : ''}
                  </div>
                  <h4 class="text-sm font-bold text-slate-900">${esc(d.title || '（待整理草案）')}</h4>
                </div>
              </div>
              <span class="text-[11px] text-slate-400 shrink-0">${esc(String(d.created_at || '').replace('T', ' ').slice(0, 16))}</span>
            </div>
            ${d.organized_summary ? `<div class="px-3 py-2 rounded-lg bg-slate-50 border-l-2 border-indigo-500 text-slate-700">${esc(d.organized_summary)}</div>` : ''}
            <div class="px-3 py-2 rounded-lg bg-slate-50/70 border border-slate-100 text-slate-600 line-clamp-2 whitespace-pre-wrap"><span class="font-semibold text-slate-400">原文：</span>${esc(d.raw_content)}</div>
            ${(d.tags || []).length ? `<div class="flex flex-wrap gap-1">${d.tags.map(t => `<span class="px-2 py-0.5 rounded bg-slate-100 text-slate-700 text-[10px]">#${esc(t)}</span>`).join('')}</div>` : ''}
            ${attHtml}
            ${footerHtml}
          </div>
        `;
      })
      .join('');
  }

  // ---------- Quick Capture Modal ----------
  function renderQcAttachments() {
    const box = document.getElementById('qc-att-preview');
    if (!box) return;
    box.innerHTML = ds.qcFiles
      .map(
        (f, i) => `
        <span class="inline-flex items-center gap-1.5 px-2.5 py-1 rounded-lg border border-slate-200 bg-white text-[11px]">
          <span>${String(f.type || '').startsWith('image/') ? '🖼' : '📄'}</span>
          <span class="badge-mono">${esc(f.name)}</span>
          <span class="text-slate-400">(${Math.max(1, Math.round(f.size / 1024))}KB)</span>
          <button type="button" data-qc-rm="${i}" class="text-rose-600 font-bold px-1">×</button>
        </span>
      `
      )
      .join('');
  }

  function openQuickCapture() {
    updateBadges();
    openModal('quick-capture-modal');
    setTimeout(() => document.getElementById('qc-content')?.focus(), 40);
  }

  async function submitQuickCapture() {
    if (ds.qcSubmitting) return;
    const txt = (document.getElementById('qc-content')?.value || '').trim();
    if (!txt && ds.qcFiles.length === 0) {
      toast('请先填写草案正文或添加至少一个附件', true);
      return;
    }
    ds.qcSubmitting = true;
    const btn = document.getElementById('qc-submit-btn');
    if (btn) {
      btn.disabled = true;
      btn.textContent = '整理中...';
    }
    try {
      let created = null;
      if (ds.qcFiles.length > 0) {
        const fd = new FormData();
        fd.append('raw_content', txt || '（附件记录）');
        fd.append('source', 'WEB_QUICK');
        fd.append('auto_triage', 'true');
        ds.qcFiles.forEach(file => fd.append('files', file, file.name));
        created = await api.createDraftMultipart(fd);
      } else {
        created = await api.createDraftJson({
          raw_content: txt,
          source: 'WEB_QUICK',
          auto_triage: true,
        });
      }
      ds.qcFiles = [];
      renderQcAttachments();
      const inp = document.getElementById('qc-content');
      if (inp) inp.value = '';
      closeModal('quick-capture-modal');
      toast(`已保存并整理：${created.title || created.draft_id}`);
      await loadDraftsView();
    } catch (err) {
      toast(`保存草案失败: ${err.message}`, true);
    } finally {
      ds.qcSubmitting = false;
      if (btn) {
        btn.disabled = false;
        btn.textContent = '保存并自动整理 (Ctrl+Enter)';
      }
    }
  }

  // ---------- Attachment Authenticated Preview ----------
  async function openAttachmentPreview(draftId, attId) {
    try {
      const draft = ds.entries.find(x => x.draft_id === draftId) || (await api.getDraft(draftId));
      const att = (draft.attachments || []).find(a => a.attachment_id === attId);
      if (!att) {
        toast('未找到该附件记录', true);
        return;
      }
      revokePreviewUrl();
      const { blob, contentType } = await api.fetchDraftAttachmentBlob(draftId, attId, { inline: true });
      const dlBlob = new Blob([blob], { type: 'application/octet-stream' });
      const dlUrl = URL.createObjectURL(dlBlob);
      ds.previewUrls.push(dlUrl);

      const titleEl = document.getElementById('draft-att-prev-title');
      if (titleEl) titleEl.textContent = `${att.original_filename} (${att.mime_type})`;
      const bodyEl = document.getElementById('draft-att-prev-body');
      if (!bodyEl) return;

      const isSafeImg = /^image\/(png|jpeg|webp|gif)/i.test(contentType);
      const isText = /^text\/|application\/json/i.test(contentType);
      let inner = '';
      if (isSafeImg) {
        const imgUrl = URL.createObjectURL(blob);
        ds.previewUrls.push(imgUrl);
        inner = `<img src="${imgUrl}" alt="${esc(att.original_filename)}" class="max-w-full rounded-xl border border-slate-200 mx-auto" />`;
      } else if (isText) {
        const text = await blob.text();
        inner = `<pre class="bg-slate-900 text-slate-100 p-4 rounded-xl badge-mono text-[11px] whitespace-pre-wrap break-words max-h-[55vh] overflow-y-auto">${esc(text.slice(0, 64000))}</pre>`;
      } else {
        inner = `<div class="p-4 rounded-xl bg-slate-50 border border-slate-200 text-slate-600">该文件类型不支持内联预览，请点击下方下载按钮查看。</div>`;
      }

      bodyEl.innerHTML = `
        <div class="flex flex-wrap items-center justify-between gap-2">
          <div class="flex flex-wrap items-center gap-1.5">
            <code class="badge-mono px-2 py-0.5 rounded bg-slate-100 text-[10px]">SHA256: ${esc(String(att.sha256 || '').slice(0, 16))}...</code>
            <span class="px-2 py-0.5 rounded-full border ${att.handover_status === 'HANDED_OVER' ? 'bg-emerald-50 text-emerald-700 border-emerald-200' : 'bg-slate-100 text-slate-600 border-slate-200'} text-[10px] font-semibold">${esc(att.handover_status)}</span>
            ${att.handover_rel_path ? `<code class="badge-mono px-2 py-0.5 rounded bg-indigo-50 text-indigo-700 text-[10px]">${esc(att.handover_rel_path)}</code>` : ''}
          </div>
          <a href="${dlUrl}" download="${esc(att.original_filename)}" class="px-3 py-1 rounded-lg bg-slate-900 text-white font-semibold">下载文件</a>
        </div>
        ${inner}
      `;
      openModal('draft-att-preview-modal');
    } catch (err) {
      toast(`加载附件失败: ${err.message}`, true);
    }
  }

  // ---------- Detail Drawer ----------
  async function openDraftDetail(draftId) {
    try {
      const d = await api.getDraft(draftId);
      ds.activeDraft = d;
      renderDraftDetail();
      openModal('draft-detail-drawer');
    } catch (err) {
      toast(`读取草案失败: ${err.message}`, true);
    }
  }

  function renderDraftDetail() {
    const d = ds.activeDraft;
    if (!d) return;
    const locked = new Set(d.user_locked_fields || []);
    const wsList = allWorkspaces();
    const matchedWs = d.matched_workspace_id
      ? wsList.find(w => w.workspace_id === d.matched_workspace_id)
      : null;

    const idEl = document.getElementById('dd-id');
    const hdEl = document.getElementById('dd-heading');
    if (idEl) idEl.textContent = `${d.draft_id} · ${SOURCE_LABELS[d.source] || d.source} · ${d.created_at}`;
    if (hdEl) hdEl.textContent = d.title || '草案详情';

    const bodyEl = document.getElementById('draft-detail-body');
    if (!bodyEl) return;

    const contentBlock =
      ds.detailTab === 'organized'
        ? `
          <div class="grid grid-cols-1 sm:grid-cols-2 gap-2.5">
            <div class="sm:col-span-2">
              <label class="block font-semibold text-slate-700 mb-1">标题 ${locked.has('title') ? '<span class="px-1.5 py-0 rounded bg-amber-50 text-amber-700 border border-amber-200 text-[10px]">已锁定</span>' : ''}</label>
              <input id="dd-title-inp" value="${esc(d.title || '')}" class="w-full px-3 py-1.5 border border-slate-200 rounded-lg bg-white" />
            </div>
            <div>
              <label class="block font-semibold text-slate-700 mb-1">领域 ${locked.has('domain') ? '<span class="px-1.5 py-0 rounded bg-amber-50 text-amber-700 border border-amber-200 text-[10px]">已锁定</span>' : ''}</label>
              <select id="dd-domain-sel" class="w-full px-2.5 py-1.5 border border-slate-200 rounded-lg bg-white">
                <option value="" ${!d.domain ? 'selected' : ''}>未设定</option>
                ${['WORK', 'LIFE', 'PERSONAL', 'OTHER'].map(v => `<option value="${v}" ${d.domain === v ? 'selected' : ''}>${esc(DOMAIN_META[v]?.label || v)} (${v})</option>`).join('')}
              </select>
            </div>
            <div>
              <label class="block font-semibold text-slate-700 mb-1">类型 ${locked.has('kind') ? '<span class="px-1.5 py-0 rounded bg-amber-50 text-amber-700 border border-amber-200 text-[10px]">已锁定</span>' : ''}</label>
              <select id="dd-kind-sel" class="w-full px-2.5 py-1.5 border border-slate-200 rounded-lg bg-white">
                <option value="" ${!d.kind ? 'selected' : ''}>未设定</option>
                ${['IDEA', 'ISSUE', 'TODO', 'NOTE'].map(v => `<option value="${v}" ${d.kind === v ? 'selected' : ''}>${esc(KIND_META[v]?.label || v)} (${v})</option>`).join('')}
              </select>
            </div>
            <div>
              <label class="block font-semibold text-slate-700 mb-1">优先级</label>
              <select id="dd-prio-sel" class="w-full px-2.5 py-1.5 border border-slate-200 rounded-lg bg-white">
                <option value="" ${!d.priority ? 'selected' : ''}>未设定</option>
                ${['P0', 'P1', 'P2', 'P3'].map(v => `<option value="${v}" ${d.priority === v ? 'selected' : ''}>${v}</option>`).join('')}
              </select>
            </div>
            <div>
              <label class="block font-semibold text-slate-700 mb-1">标签（逗号分隔）</label>
              <input id="dd-tags-inp" value="${esc((d.tags || []).join(', '))}" class="w-full px-2.5 py-1.5 border border-slate-200 rounded-lg bg-white" />
            </div>
            <div class="sm:col-span-2">
              <label class="block font-semibold text-slate-700 mb-1">整理摘要</label>
              <textarea id="dd-summary-inp" rows="3" class="w-full px-3 py-1.5 border border-slate-200 rounded-lg bg-white">${esc(d.organized_summary || '')}</textarea>
            </div>
          </div>
          ${
            (d.action_items || []).length
              ? `<div class="p-3 rounded-xl bg-slate-50 border border-slate-200 space-y-1">
                  <div class="font-semibold text-slate-700">拆解行动项</div>
                  ${d.action_items.map((it, idx) => `<div class="text-slate-700">${idx + 1}. ${esc(it)}</div>`).join('')}
                </div>`
              : ''
          }
          <div class="flex flex-wrap items-center justify-between gap-2">
            <label class="flex items-center gap-1.5 text-[11px] text-slate-600 cursor-pointer">
              <input id="dd-force-retriage" type="checkbox" class="rounded border-slate-300" />
              重整理时覆盖人工锁定字段
            </label>
            <div class="flex gap-2">
              <button id="dd-save-btn" type="button" class="px-3 py-1.5 rounded-lg bg-slate-900 hover:bg-slate-800 text-white font-semibold">保存修改</button>
              <button id="dd-retriage-btn" type="button" class="px-3 py-1.5 rounded-lg border border-indigo-200 bg-indigo-50 hover:bg-indigo-100 text-indigo-700 font-semibold">↻ 重新整理</button>
            </div>
          </div>
        `
        : `
          <div class="p-3.5 rounded-xl bg-slate-50 border border-slate-200 space-y-2">
            <div class="text-[11px] font-semibold text-indigo-700">原始输入正文（永久不可变留存）</div>
            <pre class="whitespace-pre-wrap break-words text-slate-800 font-sans leading-relaxed">${esc(d.raw_content)}</pre>
          </div>
        `;

    const attBlock = `
      <div class="p-3 rounded-xl border border-slate-200 space-y-2">
        <div class="flex items-center justify-between">
          <span class="font-bold text-slate-800">附件清单 (${(d.attachments || []).length})</span>
          ${
            d.status !== 'DISPATCHED'
              ? `<label class="px-2.5 py-1 rounded-lg border border-indigo-200 bg-indigo-50 text-indigo-700 font-semibold cursor-pointer hover:bg-indigo-100">+ 上传附件<input id="dd-add-att-input" type="file" multiple class="hidden" /></label>`
              : '<span class="px-2 py-0.5 rounded-full bg-emerald-50 text-emerald-700 border border-emerald-200 text-[10px] font-semibold">已正式交接至工作区</span>'
          }
        </div>
        ${
          (d.attachments || []).length
            ? d.attachments
                .map(
                  a => `
              <div class="p-2 rounded-lg bg-slate-50 border border-slate-200 flex flex-wrap items-center justify-between gap-2">
                <div class="min-w-0">
                  <div class="badge-mono font-semibold text-slate-800 truncate">${esc(a.original_filename)}</div>
                  <div class="text-[10.5px] text-slate-500">
                    ${Math.max(1, Math.round((a.size_bytes || 0) / 1024))} KB ·
                    ${a.handover_status === 'HANDED_OVER' ? `已交接: <code class="badge-mono">${esc(a.handover_rel_path || '')}</code>` : esc(a.handover_status)}
                  </div>
                </div>
                <div class="flex gap-1.5">
                  <button type="button" data-draft-act="preview-att" data-draft-id="${esc(d.draft_id)}" data-att-id="${esc(a.attachment_id)}" class="px-2 py-1 rounded border border-slate-200 bg-white hover:bg-slate-100">预览</button>
                  ${
                    a.handover_status !== 'HANDED_OVER'
                      ? `<button type="button" data-draft-act="del-att" data-draft-id="${esc(d.draft_id)}" data-att-id="${esc(a.attachment_id)}" class="px-2 py-1 rounded border border-rose-200 bg-rose-50 text-rose-700">移除</button>`
                      : `<button type="button" data-draft-act="jump-ws-files" data-ws-id="${esc(a.handover_workspace_id || d.dispatched_workspace_id || '')}" data-draft-id="${esc(d.draft_id)}" data-file-path="${esc(a.handover_rel_path || '')}" class="px-2 py-1 rounded bg-emerald-600 text-white">工作区查看</button>`
                  }
                </div>
              </div>
            `
                )
                .join('')
            : '<div class="text-slate-400">暂无附件</div>'
        }
      </div>
    `;

    const matchBlock = `
      <div class="p-3 rounded-xl border border-slate-200 space-y-2">
        <div class="font-bold text-slate-800">Workspace 推荐匹配</div>
        <div class="text-slate-600">
          ${matchedWs ? `当前选定：<b class="text-indigo-700">${esc(matchedWs.name)}</b> — ${esc(d.match_reason || '')}` : '当前未匹配工作区'}
        </div>
        ${
          (d.match_candidates || []).length
            ? `<div class="flex flex-wrap gap-1.5">${d.match_candidates
                .map(
                  c => `<button type="button" data-draft-act="pick-cand" data-draft-id="${esc(d.draft_id)}" data-ws-id="${esc(c.workspace_id)}" class="px-2.5 py-1 rounded-lg border ${d.matched_workspace_id === c.workspace_id ? 'border-indigo-500 bg-indigo-50 text-indigo-700 font-semibold' : 'border-slate-200 bg-white text-slate-700'}">${esc(c.workspace_name)} (${Math.round(c.confidence * 100)}%)</button>`
                )
                .join('')}</div>`
            : ''
        }
      </div>
    `;

    bodyEl.innerHTML = `
      <div class="inline-flex p-0.5 rounded-lg bg-slate-100 border border-slate-200 gap-0.5">
        <button type="button" data-dd-tab="organized" class="seg-pill ${ds.detailTab === 'organized' ? 'active' : 'text-slate-600'} px-3 py-1 rounded-md font-semibold">整理结果</button>
        <button type="button" data-dd-tab="raw" class="seg-pill ${ds.detailTab === 'raw' ? 'active' : 'text-slate-600'} px-3 py-1 rounded-md font-semibold">原始正文</button>
      </div>
      ${contentBlock}
      ${attBlock}
      ${matchBlock}
    `;

    const footEl = document.getElementById('draft-detail-foot');
    if (footEl) {
      footEl.innerHTML = `
        <div class="flex gap-2">
          <button type="button" data-draft-act="keep" data-draft-id="${esc(d.draft_id)}" class="px-3 py-1.5 rounded-lg border border-slate-200 bg-white hover:bg-slate-100">保留备忘</button>
          <button type="button" data-draft-act="archive" data-draft-id="${esc(d.draft_id)}" class="px-3 py-1.5 rounded-lg border border-slate-200 bg-white hover:bg-slate-100">归档</button>
          <button type="button" data-draft-act="delete" data-draft-id="${esc(d.draft_id)}" class="px-3 py-1.5 rounded-lg border border-rose-200 bg-rose-50 text-rose-700 hover:bg-rose-100">删除</button>
        </div>
        <div class="flex gap-2">
          ${
            d.status !== 'DISPATCHED' && d.status !== 'MERGED'
              ? `<button type="button" data-draft-act="open-dispatch" data-draft-id="${esc(d.draft_id)}" class="px-4 py-1.5 rounded-lg bg-indigo-600 hover:bg-indigo-700 text-white font-semibold">正式分派并交接附件 →</button>`
              : d.dispatched_workspace_id
                ? `<button type="button" data-draft-act="jump-ws-files" data-ws-id="${esc(d.dispatched_workspace_id)}" data-draft-id="${esc(d.draft_id)}" data-file-path="${d.dispatched_commit_sha ? esc(`drafts/${d.draft_id}/DRAFT.md`) : ''}" class="px-4 py-1.5 rounded-lg bg-emerald-600 hover:bg-emerald-700 text-white font-semibold">打开目标工作区目录 ↗</button>`
                : ''
          }
        </div>
      `;
    }
  }

  // ---------- Merge Modal ----------
  function openMergeModal() {
    const ids = Array.from(ds.selectedIds);
    const items = ids
      .map(id => ds.entries.find(x => x.draft_id === id))
      .filter(x => x && x.status !== 'DISPATCHED' && x.status !== 'MERGED');
    if (items.length < 2) {
      toast('请至少勾选 2 条可合并的草案', true);
      return;
    }
    ds.mergeTargetIds = items.map(x => x.draft_id);
    const body = document.getElementById('draft-merge-body');
    if (!body) return;
    const totalAtts = items.reduce((acc, x) => acc + (x.attachments?.length || 0), 0);
    body.innerHTML = `
      <div class="flex flex-wrap gap-1.5">
        ${items.map(x => `<span class="px-2 py-0.5 rounded-full bg-indigo-50 text-indigo-700 border border-indigo-200 badge-mono">${esc(x.draft_id)}: ${esc(x.title || '未命名')}</span>`).join('')}
      </div>
      <div>
        <label class="block font-semibold text-slate-700 mb-1">合并后标题（留空则自动整理生成）</label>
        <input id="draft-merge-title" value="${esc(`${items[0]?.title || ''} 等 ${items.length} 项合并`)}" class="w-full px-3 py-1.5 border border-slate-200 rounded-lg bg-white" />
      </div>
      <div class="text-slate-600">将保留所有源草案原文分段与共 <b>${totalAtts}</b> 份去重附件，并在合并后自动运行一次整理引擎。</div>
    `;
    openModal('draft-merge-modal');
  }

  async function confirmMerge() {
    const ids = Array.isArray(ds.mergeTargetIds) && ds.mergeTargetIds.length >= 2
      ? ds.mergeTargetIds
      : Array.from(ds.selectedIds);
    if (ids.length < 2) return;
    const btn = document.getElementById('draft-merge-confirm-btn');
    if (btn) btn.disabled = true;
    try {
      const title = document.getElementById('draft-merge-title')?.value.trim() || undefined;
      const merged = await api.mergeDrafts({
        draft_ids: ids,
        title,
        auto_triage: true,
      });
      ds.selectedIds.clear();
      ds.mergeTargetIds = [];
      closeModal('draft-merge-modal');
      toast(`已合并生成 ${merged.draft_id}`);
      await loadDraftsView();
    } catch (err) {
      toast(`合并失败: ${err.message}`, true);
    } finally {
      if (btn) btn.disabled = false;
    }
  }

  // ---------- Formal Dispatch Modal ----------
  async function openDispatchModal(draftId) {
    try {
      const d = await api.getDraft(draftId);
      ds.dispatchDraft = d;
      const wsList = allWorkspaces();
      const initialWsId = d.matched_workspace_id && wsList.some(w => w.workspace_id === d.matched_workspace_id)
        ? d.matched_workspace_id
        : wsList[0]?.workspace_id || '';
      const initialMode = wsList.length ? 'WORK_TASK' : 'NEW_WORKSPACE_PREFILL';
      await renderDispatchModal(initialWsId, initialMode, true);
      openModal('draft-dispatch-modal');
    } catch (err) {
      toast(`准备分派失败: ${err.message}`, true);
    }
  }

  async function renderDispatchModal(selectedWsId, selectedMode, handoverChecked) {
    const d = ds.dispatchDraft;
    if (!d) return;
    const wsList = allWorkspaces();
    const ws = wsList.find(w => w.workspace_id === selectedWsId) || wsList[0] || null;
    const effectiveMode = !wsList.length ? 'NEW_WORKSPACE_PREFILL' : selectedMode;
    let tasks = [];
    if (ws && effectiveMode === 'WORK_TASK') {
      try {
        const det = await api.getWorkspaceDetail(ws.workspace_id);
        tasks = det.tasks || [];
      } catch (_) {}
    }
    ds.dispatchTasks = tasks;

    const isPrefill = effectiveMode === 'NEW_WORKSPACE_PREFILL';
    const isMigrating = !isPrefill && ws?.status === 'MIGRATING';
    const isExt = ws?.git_source?.source === 'EXTERNAL';
    const relRoot = `drafts/${d.draft_id}/`;

    let syncHint = '';
    if (!ws) {
      syncHint = `<div class="p-2.5 rounded-lg bg-indigo-50 border border-indigo-200 text-indigo-800">当前集群暂无可用工作区，可直接使用草案内容预填新建 Workspace。</div>`;
    } else if (isMigrating) {
      syncHint = `<div class="p-2.5 rounded-lg bg-rose-50 border border-rose-200 text-rose-800 font-semibold">目标工作区处于 MIGRATING 迁移窗口，按 v2.1 契约禁止分派。</div>`;
    } else if (isExt) {
      syncHint = `<div class="p-2.5 rounded-lg bg-amber-50 border border-amber-200 text-amber-800">外部 Git 工作区：不改动外部仓历史，附件将以 RETAINED_FALLBACK 保留在 Control 控制台。</div>`;
    } else if (ws?.status === 'ACTIVE' || ws?.status === 'AWAITING_INPUT') {
      syncHint = `<div class="p-2.5 rounded-lg bg-amber-50 border border-amber-200 text-amber-800">工作区任务执行中：将原子提交至 Control BuiltinGit 并标记 PENDING_SYNC，避免打断运行。</div>`;
    } else {
      syncHint = `<div class="p-2.5 rounded-lg bg-emerald-50 border border-emerald-200 text-emerald-800">将原子提交 DRAFT.md 与附件至 BuiltinGit，并在节点空闲时立即 sync-files 同步且清理 Control 临时区。</div>`;
    }

    const fileList = isExt
      ? (d.attachments || []).map(a => a.original_filename)
      : ['DRAFT.md', ...(d.attachments || []).map(a => a.original_filename)];
    const body = document.getElementById('draft-dispatch-body');
    if (!body) return;
    body.innerHTML = `
      <div class="grid grid-cols-1 sm:grid-cols-2 gap-3">
        <div class="${isPrefill ? 'opacity-55' : ''}">
          <label class="block font-semibold text-slate-700 mb-1">目标 Workspace</label>
          <select id="disp-ws-sel" ${isPrefill || !wsList.length ? 'disabled' : ''} class="w-full px-2.5 py-1.5 border border-slate-200 rounded-lg bg-white disabled:bg-slate-100">
            ${wsList.length ? wsList.map(w => `<option value="${esc(w.workspace_id)}" ${w.workspace_id === ws?.workspace_id ? 'selected' : ''}>${esc(w.name)} [${esc(w.status)}]</option>`).join('') : '<option value="">（集群暂无工作区）</option>'}
          </select>
        </div>
        <div>
          <label class="block font-semibold text-slate-700 mb-1">落地推进方式</label>
          <select id="disp-mode-sel" class="w-full px-2.5 py-1.5 border border-slate-200 rounded-lg bg-white">
            ${wsList.length ? `<option value="WORK_TASK" ${effectiveMode === 'WORK_TASK' ? 'selected' : ''}>创建 WorkTask + TaskItem（默认）</option><option value="ACP_TURN" ${effectiveMode === 'ACP_TURN' ? 'selected' : ''}>直接投递至 ACP 独立会话 (draft-*)</option>` : ''}
            <option value="NEW_WORKSPACE_PREFILL" ${effectiveMode === 'NEW_WORKSPACE_PREFILL' ? 'selected' : ''}>据此预填新建 Workspace</option>
          </select>
        </div>
      </div>
      <div class="${effectiveMode === 'WORK_TASK' ? '' : 'hidden'} grid grid-cols-1 sm:grid-cols-2 gap-3">
        <div>
          <label class="block font-semibold text-slate-700 mb-1">WorkTask / TaskItem 名称</label>
          <input id="disp-task-name" value="${esc(d.title || '')}" class="w-full px-2.5 py-1.5 border border-slate-200 rounded-lg bg-white" />
        </div>
        <div>
          <label class="block font-semibold text-slate-700 mb-1">归入目标任务</label>
          <select id="disp-existing-task" class="w-full px-2.5 py-1.5 border border-slate-200 rounded-lg bg-white">
            <option value="">新建 WorkTask（含 READY TaskItem）</option>
            ${tasks.map(t => `<option value="${esc(t.task_id)}">追加至 ${esc(t.task_id)}: ${esc(t.name)}</option>`).join('')}
          </select>
        </div>
      </div>
      ${
        effectiveMode === 'WORK_TASK'
          ? `<label class="flex items-center gap-2 text-slate-700 cursor-pointer"><input id="disp-trigger-now" type="checkbox" class="rounded border-slate-300" /> 分派后立即触发调度执行（如工作区空闲则立刻开始）</label>`
          : ''
      }
      ${
        effectiveMode === 'ACP_TURN'
          ? `<div><label class="block font-semibold text-slate-700 mb-1">目标会话通道</label>
             <select id="disp-session-target" class="w-full px-2.5 py-1.5 border border-slate-200 rounded-lg bg-white">
               <option value="isolated">新建独立会话 (draft-${esc(d.draft_id.split('-').pop() || '1').toLowerCase()})</option>
               <option value="main">主会话 (main)</option>
             </select></div>`
          : ''
      }
      ${
        isPrefill
          ? `<div class="p-3 rounded-xl bg-indigo-50 border border-indigo-200 text-indigo-800">将打开「新建工作区」弹窗，并自动把整理摘要与标签预填至目标与路由关键词。</div>`
          : `<div class="p-3 rounded-xl bg-slate-50 border border-slate-200 space-y-2">
               <label class="flex items-center gap-2 font-bold text-slate-800 cursor-pointer">
                 <input id="disp-handover-chk" type="checkbox" ${handoverChecked ? 'checked' : ''} class="rounded border-slate-300" />
                 ${isExt ? '将附件标记为 RETAINED_FALLBACK 并写入任务提示词' : '正式分派同步交接 DRAFT.md 与全部附件至目标工作区目录'}
               </label>
               ${
                 handoverChecked
                   ? `<div class="flex flex-wrap gap-1.5">${fileList.map(fn => `<code class="badge-mono px-2 py-0.5 rounded bg-white border border-indigo-200 text-indigo-700">${esc(isExt ? fn : relRoot + fn)}</code>`).join('')}</div>`
                   : `<div class="text-amber-700">已关闭附件交接，仅写入任务提示词。</div>`
               }
               ${syncHint}
             </div>`
      }
    `;

    const confirmBtn = document.getElementById('draft-dispatch-confirm-btn');
    if (confirmBtn) confirmBtn.disabled = !isPrefill && (!ws || Boolean(isMigrating));

    document.getElementById('disp-ws-sel')?.addEventListener('change', e => {
      renderDispatchModal(
        e.target.value,
        document.getElementById('disp-mode-sel')?.value || 'WORK_TASK',
        Boolean(document.getElementById('disp-handover-chk')?.checked ?? handoverChecked)
      );
    });
    document.getElementById('disp-mode-sel')?.addEventListener('change', e => {
      renderDispatchModal(
        document.getElementById('disp-ws-sel')?.value || selectedWsId,
        e.target.value,
        Boolean(document.getElementById('disp-handover-chk')?.checked ?? handoverChecked)
      );
    });
    document.getElementById('disp-handover-chk')?.addEventListener('change', e => {
      renderDispatchModal(
        document.getElementById('disp-ws-sel')?.value || selectedWsId,
        document.getElementById('disp-mode-sel')?.value || 'WORK_TASK',
        Boolean(e.target.checked)
      );
    });
  }

  async function confirmDispatch() {
    const d = ds.dispatchDraft;
    if (!d) return;
    const wsId = document.getElementById('disp-ws-sel')?.value || '';
    const mode = document.getElementById('disp-mode-sel')?.value || 'WORK_TASK';
    if (mode === 'NEW_WORKSPACE_PREFILL') {
      closeModal('draft-dispatch-modal');
      closeModal('draft-detail-drawer');
      if (typeof openCreateWorkspacePrefill === 'function') {
        openCreateWorkspacePrefill(d);
      }
      return;
    }

    const btn = document.getElementById('draft-dispatch-confirm-btn');
    if (btn) btn.disabled = true;
    try {
      const resp = await api.dispatchDraft(d.draft_id, {
        workspace_id: wsId,
        mode,
        existing_task_id: document.getElementById('disp-existing-task')?.value || null,
        task_name: document.getElementById('disp-task-name')?.value?.trim() || null,
        session_target: document.getElementById('disp-session-target')?.value || null,
        trigger_immediately: Boolean(document.getElementById('disp-trigger-now')?.checked),
        handover_attachments: Boolean(document.getElementById('disp-handover-chk')?.checked),
      });
      closeModal('draft-dispatch-modal');
      closeModal('draft-detail-drawer');
      ds.selectedIds.delete(d.draft_id);
      toast(`分派成功（${resp.node_sync_state}）${resp.handover_dir ? ` · 已交接至 ${resp.handover_dir}` : ''}`);
      await Promise.all([loadDraftsView(), refreshData()]);
    } catch (err) {
      toast(`正式分派失败: ${err.message}`, true);
    } finally {
      if (btn) btn.disabled = false;
    }
  }

  // ---------- Triage Settings Drawer ----------
  async function openTriageSettings() {
    try {
      const cfg = await api.getDraftTriageSettings();
      ds.triageSettings = cfg;
      const endpoints = (state.resources || []).filter(r => r.spec?.kind === 'ENDPOINT');
      const profiles = (state.clusterProfiles || [])
        .map(v => v?.profile)
        .filter(p => p?.id && p.available);
      const nodes = state.nodes || [];
      const body = document.getElementById('draft-triage-settings-body');
      if (!body) return;

      body.innerHTML = `
        <div class="p-3 rounded-xl border border-slate-200 space-y-2">
          <div class="font-bold text-slate-800">整理引擎 Provider 选择</div>
          <label class="flex items-start gap-2 p-2.5 rounded-lg border border-slate-200 bg-slate-50 cursor-pointer">
            <input type="radio" name="ts-mode" value="RULES_ONLY" ${cfg.mode === 'RULES_ONLY' ? 'checked' : ''} class="mt-0.5" />
            <span><b>仅内置规则引擎 (RULES_ONLY)</b><br/><span class="text-slate-500">毫秒级零依赖，基于快捷语法与路由关键词打分匹配</span></span>
          </label>
          <label class="flex items-start gap-2 p-2.5 rounded-lg border border-slate-200 bg-slate-50 cursor-pointer">
            <input type="radio" name="ts-mode" value="LLM_API" ${cfg.mode === 'LLM_API' ? 'checked' : ''} class="mt-0.5" />
            <span><b>轻量 LLM API (LLM_API)</b><br/><span class="text-slate-500">复用「资产与凭据」中已托管的 ENDPOINT 与 API_TOKEN 凭据，异常自动降级 L1 规则</span></span>
          </label>
          <label class="flex items-start gap-2 p-2.5 rounded-lg border border-slate-200 bg-slate-50 cursor-pointer">
            <input type="radio" name="ts-mode" value="ACP_AGENT" ${cfg.mode === 'ACP_AGENT' ? 'checked' : ''} class="mt-0.5" />
            <span><b>集群 ACP Agent (ACP_AGENT)</b><br/><span class="text-slate-500">在健康节点以只读无工具沙箱运行整理推理，无需额外 API Key</span></span>
          </label>
        </div>
        <div class="p-3 rounded-xl border border-slate-200 space-y-2">
          <div class="font-bold text-slate-800">LLM_API 参数</div>
          <select id="ts-endpoint" class="w-full px-2.5 py-1.5 border border-slate-200 rounded-lg bg-white">
            <option value="">请选择 ENDPOINT 共享资源...</option>
            ${endpoints.map(r => `<option value="${esc(r.resource_id)}" ${cfg.llm_endpoint_resource_id === r.resource_id ? 'selected' : ''}>${esc(r.name)} (${esc(r.spec?.endpoint_url || '')})</option>`).join('')}
          </select>
          <div class="grid grid-cols-2 gap-2">
            <input id="ts-model" value="${esc(cfg.llm_model_override || '')}" placeholder="模型覆盖（可选）" class="px-2.5 py-1.5 border border-slate-200 rounded-lg bg-white" />
            <input id="ts-timeout" type="number" min="5" max="180" value="${cfg.llm_timeout_secs || 25}" class="px-2.5 py-1.5 border border-slate-200 rounded-lg bg-white" />
          </div>
        </div>
        <div class="p-3 rounded-xl border border-slate-200 space-y-2">
          <div class="font-bold text-slate-800">ACP_AGENT 只读沙箱参数</div>
          <div class="grid grid-cols-2 gap-2">
            <select id="ts-profile" class="px-2.5 py-1.5 border border-slate-200 rounded-lg bg-white">
              <option value="">自动选择可用 Profile</option>
              ${profiles.map(p => `<option value="${esc(p.id)}" ${cfg.acp_agent_profile === p.id ? 'selected' : ''}>${esc(p.name || p.id)}</option>`).join('')}
            </select>
            <select id="ts-node" class="px-2.5 py-1.5 border border-slate-200 rounded-lg bg-white">
              <option value="">自动选择健康节点</option>
              ${nodes.map(n => `<option value="${esc(n.node_id)}" ${cfg.acp_preferred_node_id === n.node_id ? 'selected' : ''}>${esc(n.name || n.node_id)}</option>`).join('')}
            </select>
          </div>
          <div class="p-2 rounded-lg bg-cyan-50 border border-cyan-200 text-cyan-900 text-[11px]">沙箱隔离保证：ACP 整理接口硬性拒绝一切 fs/*、terminal/* 与权限审批请求，阻断 Prompt 注入。</div>
        </div>
      `;
      openModal('draft-triage-settings-drawer');
    } catch (err) {
      toast(`加载整理设置失败: ${err.message}`, true);
    }
  }

  function collectTriageSettingsPayload() {
    const mode = document.querySelector('input[name="ts-mode"]:checked')?.value || 'RULES_ONLY';
    const rawTimeout = Number(document.getElementById('ts-timeout')?.value || 25);
    const llmTimeoutSecs = Math.min(
      180,
      Math.max(5, Math.round(Number.isFinite(rawTimeout) ? rawTimeout : 25))
    );
    return {
      mode,
      llm_endpoint_resource_id: document.getElementById('ts-endpoint')?.value || null,
      llm_model_override: document.getElementById('ts-model')?.value?.trim() || null,
      llm_timeout_secs: llmTimeoutSecs,
      enable_vision_for_images: Boolean(ds.triageSettings?.enable_vision_for_images),
      acp_agent_profile: document.getElementById('ts-profile')?.value || null,
      acp_preferred_node_id: document.getElementById('ts-node')?.value || null,
    };
  }

  async function saveTriageSettings() {
    try {
      const cfg = await api.updateDraftTriageSettings(collectTriageSettingsPayload());
      ds.triageSettings = cfg;
      updateBadges();
      closeModal('draft-triage-settings-drawer');
      toast(`已保存整理引擎设置：${cfg.mode}`);
    } catch (err) {
      toast(`保存失败: ${err.message}`, true);
    }
  }

  async function testTriageSettings() {
    const btn = document.getElementById('draft-triage-test-btn');
    if (btn) btn.disabled = true;
    try {
      const res = await api.testDraftTriageSettings(collectTriageSettingsPayload());
      toast(
        res.ok ? `连通成功 (${res.latency_ms}ms): ${res.detail}` : `连通失败: ${res.detail}`,
        !res.ok
      );
    } catch (err) {
      toast(`测试失败: ${err.message}`, true);
    } finally {
      if (btn) btn.disabled = false;
    }
  }

  // ---------- Webhook / Shortcuts Drawer ----------
  async function openWebhookDrawer() {
    try {
      ds.ingestTokens = await api.listDraftIngestTokens();
      renderWebhookDrawer();
      openModal('draft-webhook-drawer');
    } catch (err) {
      toast(`加载外部接入配置失败: ${err.message}`, true);
    }
  }

  function renderWebhookDrawer() {
    const body = document.getElementById('draft-webhook-body');
    if (!body) return;
    const baseUrl = window?.location?.origin || 'http://127.0.0.1:8080';
    const sampleTok = ds.latestPlaintextToken || '<INGEST_TOKEN>';
    const snippets = {
      'curl-json': `curl -X POST ${baseUrl}/api/v1/ingest/drafts \\\n  -H "Authorization: Bearer ${sampleTok}" \\\n  -H "Idempotency-Key: shortcut-$(date +%s)" \\\n  -H "Content-Type: application/json" \\\n  -d '{"content":"@工作 !P1 随手上报待排查问题","attachments":[]}'`,
      'curl-multi': `curl -X POST ${baseUrl}/api/v1/ingest/drafts \\\n  -H "Authorization: Bearer ${sampleTok}" \\\n  -F "content=线上报错截图见附件" \\\n  -F "files=@/tmp/error.png"`,
      ios: `iOS 快捷指令步骤：\n1. 请求输入文本或接收分享菜单截图\n2. 如含图片 -> Base64 编码\n3. 获取 URL 内容：POST ${baseUrl}/api/v1/ingest/drafts\n4. Header：Authorization: Bearer ${sampleTok} 与 Idempotency-Key: <UUID>\n5. JSON 体：{"content": 文本, "attachments": [...] }`,
    };

    body.innerHTML = `
      ${
        ds.latestPlaintextToken
          ? `<div class="p-3 rounded-xl bg-emerald-50 border border-emerald-200 space-y-1.5">
              <div class="font-bold text-emerald-900">新接入令牌明文（仅此一次完整显示，请立即妥善保存）</div>
              <div class="flex items-center gap-2">
                <code class="badge-mono px-2 py-1 rounded bg-white border border-emerald-300 text-emerald-900 flex-1 overflow-x-auto">${esc(ds.latestPlaintextToken)}</code>
                <button type="button" data-wh-copy="${esc(ds.latestPlaintextToken)}" class="px-2.5 py-1 rounded bg-emerald-600 text-white font-semibold">复制</button>
              </div>
            </div>`
          : ''
      }
      <form id="wh-create-form" class="p-3 rounded-xl border border-slate-200 bg-slate-50 space-y-2">
        <div class="font-bold text-slate-800">签发最小权限接入令牌</div>
        <div class="grid grid-cols-1 sm:grid-cols-3 gap-2">
          <input id="wh-tok-name" placeholder="名称，如 iPhone 快捷指令" class="px-2.5 py-1.5 border border-slate-200 rounded-lg bg-white" />
          <select id="wh-tok-source" class="px-2.5 py-1.5 border border-slate-200 rounded-lg bg-white">
            <option value="SHORTCUT">SHORTCUT (快捷指令)</option>
            <option value="WEBHOOK">WEBHOOK (外部推送)</option>
          </select>
          <select id="wh-tok-domain" class="px-2.5 py-1.5 border border-slate-200 rounded-lg bg-white">
            <option value="">默认领域（自动）</option>
            <option value="WORK">WORK (工作)</option>
            <option value="LIFE">LIFE (生活)</option>
            <option value="PERSONAL">PERSONAL (个人)</option>
          </select>
        </div>
        <div class="flex gap-2">
          <input id="wh-tok-hint" placeholder="默认工作区线索（可选，如 计费）" class="flex-1 px-2.5 py-1.5 border border-slate-200 rounded-lg bg-white" />
          <button type="submit" class="px-3.5 py-1.5 rounded-lg bg-indigo-600 hover:bg-indigo-700 text-white font-semibold">+ 创建令牌</button>
        </div>
      </form>

      <div class="space-y-2">
        <div class="font-bold text-slate-800">已签发令牌 (${ds.ingestTokens.length})</div>
        ${
          ds.ingestTokens.length
            ? ds.ingestTokens
                .map(
                  tk => `<div class="p-2.5 rounded-xl border border-slate-200 bg-white flex flex-wrap items-center justify-between gap-2">
                    <div>
                      <div class="font-semibold text-slate-800">${esc(tk.name)} <code class="badge-mono px-1.5 py-0.5 rounded bg-slate-100 text-[10px]">${esc(tk.masked_prefix)}</code></div>
                      <div class="text-[10.5px] text-slate-500">来源: ${esc(tk.default_source)} · 默认领域: ${esc(tk.default_domain || '自动')}${tk.default_workspace_hint ? ` · 线索: ${esc(tk.default_workspace_hint)}` : ''}</div>
                    </div>
                    <div class="flex gap-1.5 items-center">
                      <button type="button" data-wh-act="toggle" data-tok-id="${esc(tk.token_id)}" data-enabled="${tk.enabled}" class="px-2 py-1 rounded border ${tk.enabled ? 'border-emerald-200 bg-emerald-50 text-emerald-700' : 'border-slate-200 bg-slate-100 text-slate-500'}">${tk.enabled ? '已启用' : '已停用'}</button>
                      <button type="button" data-wh-act="rotate" data-tok-id="${esc(tk.token_id)}" class="px-2 py-1 rounded border border-slate-200 bg-white hover:bg-slate-50">轮换</button>
                      <button type="button" data-wh-act="delete" data-tok-id="${esc(tk.token_id)}" class="px-2 py-1 rounded border border-rose-200 bg-rose-50 text-rose-700">吊销</button>
                    </div>
                  </div>`
                )
                .join('')
            : '<div class="text-slate-400">暂无外部接入令牌</div>'
        }
      </div>

      <div class="p-3 rounded-xl border border-slate-200 space-y-2">
        <div class="flex flex-wrap items-center justify-between gap-2">
          <div class="inline-flex p-0.5 rounded-lg bg-slate-100 border border-slate-200 gap-0.5">
            <button type="button" data-wh-tab="curl-json" class="seg-pill ${ds.webhookExampleTab === 'curl-json' ? 'active' : 'text-slate-600'} px-2.5 py-1 rounded-md font-semibold">curl (JSON)</button>
            <button type="button" data-wh-tab="curl-multi" class="seg-pill ${ds.webhookExampleTab === 'curl-multi' ? 'active' : 'text-slate-600'} px-2.5 py-1 rounded-md font-semibold">curl (Multipart)</button>
            <button type="button" data-wh-tab="ios" class="seg-pill ${ds.webhookExampleTab === 'ios' ? 'active' : 'text-slate-600'} px-2.5 py-1 rounded-md font-semibold">iOS 快捷指令</button>
          </div>
          <button type="button" data-wh-copy="${esc(snippets[ds.webhookExampleTab])}" class="px-2.5 py-1 rounded-lg border border-slate-200 bg-white hover:bg-slate-50 font-semibold">复制示例</button>
        </div>
        <pre class="bg-slate-900 text-slate-100 p-3 rounded-xl badge-mono text-[11px] whitespace-pre-wrap break-words">${esc(snippets[ds.webhookExampleTab])}</pre>
      </div>
    `;
  }

  // ---------- Bind Events ----------
  document.getElementById('open-quick-capture-btn')?.addEventListener('click', openQuickCapture);
  document.getElementById('open-draft-triage-settings-btn')?.addEventListener('click', openTriageSettings);
  document.getElementById('open-draft-webhook-btn')?.addEventListener('click', openWebhookDrawer);
  document.getElementById('qc-submit-btn')?.addEventListener('click', submitQuickCapture);
  document.getElementById('draft-batch-merge-btn')?.addEventListener('click', openMergeModal);
  document.getElementById('draft-merge-confirm-btn')?.addEventListener('click', confirmMerge);
  document.getElementById('draft-dispatch-confirm-btn')?.addEventListener('click', confirmDispatch);
  document.getElementById('draft-triage-save-btn')?.addEventListener('click', saveTriageSettings);
  document.getElementById('draft-triage-test-btn')?.addEventListener('click', testTriageSettings);

  document.getElementById('draft-batch-clear-btn')?.addEventListener('click', () => {
    ds.selectedIds.clear();
    renderInbox();
  });
  document.getElementById('draft-batch-retriage-btn')?.addEventListener('click', async () => {
    const ids = Array.from(ds.selectedIds);
    let failCount = 0;
    for (const id of ids) {
      try {
        await api.retriageDraft(id);
      } catch (_) {
        failCount++;
      }
    }
    await loadDraftsView();
    if (failCount > 0) {
      toast(`批量重整理完成，但有 ${failCount} 条失败`, true);
    } else {
      toast('已完成批量重整理');
    }
  });
  document.getElementById('draft-batch-keep-btn')?.addEventListener('click', async () => {
    const ids = Array.from(ds.selectedIds);
    let failCount = 0;
    for (const id of ids) {
      try {
        await api.patchDraft(id, { status: 'KEPT' });
        ds.selectedIds.delete(id);
      } catch (_) {
        failCount++;
      }
    }
    await loadDraftsView();
    if (failCount > 0) {
      toast(`部分保留失败（失败 ${failCount} 条）`, true);
    } else {
      toast('已标记为备忘保留');
    }
  });
  document.getElementById('draft-batch-archive-btn')?.addEventListener('click', async () => {
    const ids = Array.from(ds.selectedIds);
    let failCount = 0;
    for (const id of ids) {
      try {
        await api.patchDraft(id, { status: 'ARCHIVED' });
        ds.selectedIds.delete(id);
      } catch (_) {
        failCount++;
      }
    }
    await loadDraftsView();
    if (failCount > 0) {
      toast(`部分归档失败（失败 ${failCount} 条）`, true);
    } else {
      toast('已批量归档');
    }
  });

  document.getElementById('draft-filter-domain')?.addEventListener('change', e => {
    ds.domain = e.target.value;
    loadDraftsView();
  });
  document.getElementById('draft-filter-kind')?.addEventListener('change', e => {
    ds.kind = e.target.value;
    loadDraftsView();
  });
  document.getElementById('draft-filter-workspace')?.addEventListener('change', e => {
    ds.workspace = e.target.value;
    loadDraftsView();
  });
  document.getElementById('draft-filter-search')?.addEventListener('input', e => {
    ds.search = e.target.value;
    clearTimeout(ds.searchTimer);
    ds.searchTimer = setTimeout(() => loadDraftsView(), 220);
  });

  document.querySelectorAll('.qc-chip').forEach(btn => {
    btn.addEventListener('click', () => {
      const inp = document.getElementById('qc-content');
      if (!inp) return;
      inp.value = `${inp.value ? `${inp.value} ` : ''}${btn.dataset.token || ''}`;
      inp.focus();
    });
  });

  document.getElementById('qc-file-input')?.addEventListener('change', e => {
    ds.qcFiles.push(...Array.from(e.target.files || []));
    renderQcAttachments();
    e.target.value = '';
  });

  const qcDrop = document.getElementById('qc-dropzone');
  qcDrop?.addEventListener('dragover', e => {
    e.preventDefault();
    qcDrop.classList.add('dragover');
  });
  qcDrop?.addEventListener('dragleave', () => qcDrop.classList.remove('dragover'));
  qcDrop?.addEventListener('drop', e => {
    e.preventDefault();
    qcDrop.classList.remove('dragover');
    if (e.dataTransfer?.files?.length) {
      ds.qcFiles.push(...Array.from(e.dataTransfer.files));
      renderQcAttachments();
    }
  });

  document.getElementById('qc-content')?.addEventListener('paste', e => {
    const items = e.clipboardData?.items || [];
    const added = [];
    for (const item of items) {
      if (item.type && item.type.startsWith('image/')) {
        const f = item.getAsFile();
        if (f) {
          const named = new File([f], `pasted-${Date.now()}.png`, { type: f.type });
          added.push(named);
        }
      }
    }
    if (added.length) {
      ds.qcFiles.push(...added);
      renderQcAttachments();
      toast(`已从剪贴板粘贴 ${added.length} 张截图`);
    }
  });

  document.getElementById('qc-content')?.addEventListener('keydown', e => {
    if ((e.ctrlKey || e.metaKey) && e.key === 'Enter') {
      e.preventDefault();
      submitQuickCapture();
    }
  });

  document.addEventListener('keydown', e => {
    if (!e.altKey || e.isComposing || e.ctrlKey || e.metaKey || e.shiftKey) return;
    if (e.key !== 'n' && e.key !== 'N') return;
    const tgt = e.target;
    if (
      tgt &&
      (tgt.tagName === 'INPUT' ||
        tgt.tagName === 'TEXTAREA' ||
        tgt.tagName === 'SELECT' ||
        tgt.isContentEditable ||
        tgt.closest?.('#wc-pty-terminal'))
    ) {
      return;
    }
    e.preventDefault();
    openQuickCapture();
  });

  // Delegated listeners for drafts tab, detail drawer, preview, and webhook drawer
  document.addEventListener('click', async e => {

    const rmQc = e.target.closest('[data-qc-rm]');
    if (rmQc) {
      ds.qcFiles.splice(Number(rmQc.dataset.qcRm), 1);
      renderQcAttachments();
      return;
    }

    const sub = e.target.closest('[data-draft-subtab]');
    if (sub) {
      ds.subTab = sub.dataset.draftSubtab;
      await loadDraftsView();
      return;
    }

    const kpi = e.target.closest('[data-draft-kpi]');
    if (kpi) {
      const target = kpi.dataset.draftKpi;
      if (target === 'LIFE') {
        ds.subTab = 'ALL';
        ds.domain = 'LIFE';
        const sel = document.getElementById('draft-filter-domain');
        if (sel) sel.value = 'LIFE';
      } else {
        ds.subTab = target;
      }
      await loadDraftsView();
      return;
    }

    const ddTab = e.target.closest('[data-dd-tab]');
    if (ddTab) {
      ds.detailTab = ddTab.dataset.ddTab;
      renderDraftDetail();
      return;
    }

    if (e.target.id === 'dd-save-btn' && ds.activeDraft) {
      try {
        const d = ds.activeDraft;
        const payload = {};
        const nextTitle = (document.getElementById('dd-title-inp')?.value ?? '').trim();
        if (nextTitle !== (d.title || '').trim()) payload.title = nextTitle;

        const nextDomain = document.getElementById('dd-domain-sel')?.value || '';
        if (nextDomain && nextDomain !== (d.domain || '')) payload.domain = nextDomain;

        const nextKind = document.getElementById('dd-kind-sel')?.value || '';
        if (nextKind && nextKind !== (d.kind || '')) payload.kind = nextKind;

        const nextPrio = document.getElementById('dd-prio-sel')?.value || '';
        if (nextPrio && nextPrio !== (d.priority || '')) payload.priority = nextPrio;

        const nextTags = (document.getElementById('dd-tags-inp')?.value || '')
          .split(/[,，]/)
          .map(s => s.trim())
          .filter(Boolean);
        const prevTags = d.tags || [];
        if (JSON.stringify(nextTags) !== JSON.stringify(prevTags)) payload.tags = nextTags;

        const nextSummary = (document.getElementById('dd-summary-inp')?.value ?? '').trim();
        if (nextSummary !== (d.organized_summary || '').trim()) payload.organized_summary = nextSummary;

        if (!Object.keys(payload).length) {
          toast('未检测到字段修改');
          return;
        }
        payload.lock_edited_fields = true;
        const updated = await api.patchDraft(d.draft_id, payload);
        ds.activeDraft = updated;
        renderDraftDetail();
        await loadDraftsView();
        toast('已保存草案编辑');
      } catch (err) {
        toast(`保存失败: ${err.message}`, true);
      }
      return;
    }

    if (e.target.id === 'dd-retriage-btn' && ds.activeDraft) {
      try {
        const force = Boolean(document.getElementById('dd-force-retriage')?.checked);
        ds.activeDraft = await api.retriageDraft(ds.activeDraft.draft_id, { force_overwrite: force });
        renderDraftDetail();
        await loadDraftsView();
        toast('已完成重整理');
      } catch (err) {
        toast(`重整理失败: ${err.message}`, true);
      }
      return;
    }

    const whTab = e.target.closest('[data-wh-tab]');
    if (whTab) {
      ds.webhookExampleTab = whTab.dataset.whTab;
      renderWebhookDrawer();
      return;
    }
    const whCopy = e.target.closest('[data-wh-copy]');
    if (whCopy) {
      const txt = whCopy.dataset.whCopy || '';
      try {
        if (typeof copyTextWithFallback === 'function') {
          await copyTextWithFallback(txt);
        } else if (navigator.clipboard?.writeText) {
          await navigator.clipboard.writeText(txt);
        } else {
          throw new Error('当前上下文不支持剪贴板写入');
        }
        toast('已复制到剪贴板');
      } catch (err) {
        toast(`复制失败，请手动选中复制: ${err.message}`, true);
      }
      return;
    }
    const whAct = e.target.closest('[data-wh-act]');
    if (whAct) {
      const act = whAct.dataset.whAct;
      const tid = whAct.dataset.tokId;
      try {
        if (act === 'toggle') {
          await api.patchDraftIngestToken(tid, { enabled: whAct.dataset.enabled !== 'true' });
        } else if (act === 'rotate') {
          const resp = await api.rotateDraftIngestToken(tid);
          ds.latestPlaintextToken = resp.plaintext_token;
          toast('令牌已轮换，请复制新明文');
        } else if (act === 'delete') {
          await api.deleteDraftIngestToken(tid);
          ds.latestPlaintextToken = null;
          toast('已吊销令牌');
        }
        await openWebhookDrawer();
      } catch (err) {
        toast(`操作失败: ${err.message}`, true);
      }
      return;
    }

    const actBtn = e.target.closest('[data-draft-act]');
    if (!actBtn) return;
    const act = actBtn.dataset.draftAct;
    const did = actBtn.dataset.draftId;
    try {
      if (act === 'open-detail') {
        await openDraftDetail(did);
      } else if (act === 'open-dispatch') {
        await openDispatchModal(did);
      } else if (act === 'retriage') {
        await api.retriageDraft(did);
        await loadDraftsView();
        toast('已完成重整理');
      } else if (act === 'keep') {
        await api.patchDraft(did, { status: 'KEPT' });
        ds.selectedIds.delete(did);
        closeModal('draft-detail-drawer');
        await loadDraftsView();
        toast('已保留为备忘');
      } else if (act === 'archive') {
        await api.patchDraft(did, { status: 'ARCHIVED' });
        ds.selectedIds.delete(did);
        closeModal('draft-detail-drawer');
        await loadDraftsView();
        toast('已归档草案');
      } else if (act === 'delete') {
        await api.deleteDraft(did);
        ds.selectedIds.delete(did);
        closeModal('draft-detail-drawer');
        await loadDraftsView();
        toast('已删除草案');
      } else if (act === 'pick-cand' && ds.activeDraft) {
        ds.activeDraft = await api.patchDraft(did, {
          matched_workspace_id: actBtn.dataset.wsId,
          lock_edited_fields: true,
        });
        renderDraftDetail();
        await loadDraftsView();
      } else if (act === 'preview-att') {
        await openAttachmentPreview(did, actBtn.dataset.attId);
      } else if (act === 'del-att') {
        await api.deleteDraftAttachment(did, actBtn.dataset.attId);
        ds.activeDraft = await api.getDraft(did);
        renderDraftDetail();
        await loadDraftsView();
        toast('已移除附件');
      } else if (act === 'jump-ws-files') {
        closeModal('draft-detail-drawer');
        const filePath = actBtn.dataset.filePath || undefined;
        await openWorkspaceFiles(actBtn.dataset.wsId, filePath);
      }
    } catch (err) {
      toast(`操作失败: ${err.message}`, true);
    }
  });

  document.addEventListener('submit', async e => {
    if (e.target?.id === 'wh-create-form') {
      e.preventDefault();
      const name = document.getElementById('wh-tok-name')?.value?.trim() || '';
      if (!name) {
        toast('请填写令牌名称', true);
        return;
      }
      try {
        const resp = await api.createDraftIngestToken({
          name,
          default_source: document.getElementById('wh-tok-source')?.value || 'WEBHOOK',
          default_domain: document.getElementById('wh-tok-domain')?.value || null,
          default_workspace_hint: document.getElementById('wh-tok-hint')?.value?.trim() || null,
        });
        ds.latestPlaintextToken = resp.plaintext_token;
        await openWebhookDrawer();
        toast('已签发接入令牌');
      } catch (err) {
        toast(`签发失败: ${err.message}`, true);
      }
    }
  });

  document.addEventListener('change', async e => {
    const sel = e.target.closest?.('[data-draft-select]');
    if (sel) {
      const id = sel.dataset.draftSelect;
      if (sel.checked) ds.selectedIds.add(id);
      else ds.selectedIds.delete(id);
      renderInbox();
      return;
    }
    if (e.target?.id === 'dd-add-att-input' && e.target.files?.length && ds.activeDraft) {
      const fd = new FormData();
      Array.from(e.target.files).forEach(f => fd.append('files', f, f.name));
      e.target.value = '';
      try {
        await api.uploadDraftAttachmentsMultipart(ds.activeDraft.draft_id, fd);
        ds.activeDraft = await api.getDraft(ds.activeDraft.draft_id);
        renderDraftDetail();
        await loadDraftsView();
        toast('附件已上传');
      } catch (err) {
        toast(`上传附件失败: ${err.message}`, true);
      }
    }
  });

  return {
    loadDraftsView,
    refreshDraftsBadge,
    openQuickCapture,
    cleanupModal,
  };
}
