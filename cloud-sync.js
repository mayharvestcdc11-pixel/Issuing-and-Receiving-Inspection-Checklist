/**
 * May Harvest Corporation - Issuing & Receiving Inspection Checklist (QAC032-04)
 * Cloudflare D1 Cloud Sync + localStorage Offline Backup
 * Features: adaptive polling, cross-tab storage sync, stale-tab update banner,
 *           QA PIN header support, photo URL normalization, storage quota guard
 */
(function () {
  'use strict';

    const APP_VERSION = '2026-12-30.6';

  const RECORDS_KEY = 'qac032_04_records';
  const DOC_KEY = 'qac032_04_doc';
  const HIST_KEY = 'qac032_04_dochist';
  const DEL_KEY = 'qac032_04_deleted';
  const RESET_KEY = 'qac032_04_reset_at';
  const PIN_KEY = 'qac032_04_qa_pin';
  const SIG_KEY = 'qac032_04_sig_registry';
  const PERS_KEY = 'qac032_04_personnel_registry';
  const META_KEY = 'qac032_04_sync_meta';
  const DIRTY_KEY = 'qac032_04_sync_dirty';

  const FALLBACK_API_BASE = 'https://issuing-and-receiving-inspection-checklist.mayharvestcdc11.workers.dev';
  const ACTIVE_POLL_MS = 8000;
  const IDLE_POLL_MS = 20000;
  const IDLE_THRESHOLD_MS = 120000;
  const DEBOUNCE_MS = 450;

  let isSyncing = false;
  let syncDonePromise = null;
  let resolveSyncDone = null;
  let pushTimer = null;

  function markSyncStart() {
    isSyncing = true;
    if (!syncDonePromise) {
      syncDonePromise = new Promise((res) => { resolveSyncDone = res; });
    }
  }

  function markSyncEnd() {
    isSyncing = false;
    if (resolveSyncDone) {
      const r = resolveSyncDone;
      syncDonePromise = null;
      resolveSyncDone = null;
      r();
    }
  }

  async function waitForSyncIdle(maxWaitMs = 12000) {
    const deadline = Date.now() + maxWaitMs;
    while (isSyncing && Date.now() < deadline) {
      const p = syncDonePromise;
      if (!p) break;
      await Promise.race([
        p,
        new Promise((res) => setTimeout(res, Math.max(50, deadline - Date.now())))
      ]);
    }
    return !isSyncing;
  }
  let pollTimer = null;
  let lastActivityAt = Date.now();
  let lastServerRev = 0;
  let lastServerUpdatedAt = '';
  let lastAutoPushSignature = '';
  let pendingPushAfterSync = false;
  let lastError = null;
  let storageFull = false;

  function getApiBase() {
    if (typeof location !== 'undefined' && (location.protocol === 'http:' || location.protocol === 'https:')) {
      return '';
    }
    return FALLBACK_API_BASE;
  }

  function sameIsoTimestamp(a, b) {
    if (!a || !b) return false;
    if (String(a) === String(b)) return true;
    const ta = Date.parse(a);
    const tb = Date.parse(b);
    return Number.isFinite(ta) && Number.isFinite(tb) && ta === tb;
  }

  function stableStringify(val) {
    if (val === null || typeof val !== 'object') {
      return JSON.stringify(val);
    }
    if (Array.isArray(val)) {
      return '[' + val.map((item) => (item === undefined ? 'null' : stableStringify(item))).join(',') + ']';
    }
    const keys = Object.keys(val).sort();
    const parts = [];
    for (const k of keys) {
      if (val[k] === undefined) continue;
      parts.push(JSON.stringify(k) + ':' + stableStringify(val[k]));
    }
    return '{' + parts.join(',') + '}';
  }

  function hasWindow() {
    return typeof window !== 'undefined' && typeof localStorage !== 'undefined';
  }

  function readJson(key, fallback) {
    if (!hasWindow()) return fallback;
    try {
      const raw = localStorage.getItem(key);
      if (!raw) return fallback;
      const parsed = JSON.parse(raw);
      return parsed == null ? fallback : parsed;
    } catch (_) {
      return fallback;
    }
  }

  function isQuotaError(err) {
    if (!err) return false;
    return (
      err.name === 'QuotaExceededError' ||
      err.name === 'NS_ERROR_DOM_QUOTA_REACHED' ||
      err.code === 22 ||
      err.code === 1014
    );
  }

  function writeJson(key, value) {
    if (!hasWindow()) return true;
    try {
      localStorage.setItem(key, JSON.stringify(value));
      return true;
    } catch (err) {
      if (isQuotaError(err)) {
        storageFull = true;
        setCloudStatus('offline', 'Browser Storage Full — Backup & Reset needed');
      }
      return false;
    }
  }

  function getLocalTimestamp() {
    const m = readJson(META_KEY, {});
    return (m && m.lastUpdated) || '';
  }

  function setLocalTimestamp(iso) {
    writeJson(META_KEY, { lastUpdated: iso });
  }

  function isDirty() {
    if (!hasWindow()) return false;
    try { return localStorage.getItem(DIRTY_KEY) === '1'; } catch (_) { return false; }
  }

  function setDirty(val) {
    if (!hasWindow()) return;
    try {
      if (val) localStorage.setItem(DIRTY_KEY, '1');
      else localStorage.removeItem(DIRTY_KEY);
    } catch (_) {}
  }

  function getLocalRecordCount() {
    const arr = readJson(RECORDS_KEY, []);
    return Array.isArray(arr) ? arr.length : 0;
  }

  function onlineLabel() {
    const cnt = getLocalRecordCount();
    return `Cloud Live (${cnt})`;
  }

  function normalizeRecordsForLocal(records) {
    const apiBase = getApiBase();
    if (!apiBase || !Array.isArray(records)) return Array.isArray(records) ? records : [];
    return records.map((r) => {
      if (r && r.data && typeof r.data.ackPhoto === 'string' && r.data.ackPhoto.startsWith('/api/photos/')) {
        return {
          ...r,
          data: {
            ...r.data,
            ackPhoto: apiBase + r.data.ackPhoto
          }
        };
      }
      return r;
    });
  }

  function normalizeRecordsForServer(records) {
    if (!Array.isArray(records)) return [];
    const prefix = FALLBACK_API_BASE + '/api/photos/';
    return records.map((r) => {
      if (r && r.data && typeof r.data.ackPhoto === 'string' && r.data.ackPhoto.startsWith(prefix)) {
        return {
          ...r,
          data: {
            ...r.data,
            ackPhoto: '/api/photos/' + r.data.ackPhoto.slice(prefix.length)
          }
        };
      }
      return r;
    });
  }

  function checkAppVersion(remoteVersion) {
    if (!remoteVersion || typeof document === 'undefined' || !document.body) return;
    if (String(remoteVersion) === APP_VERSION) return;
    let banner = document.getElementById('mhcUpdateBanner');
    if (banner) return;
    banner = document.createElement('button');
    banner.id = 'mhcUpdateBanner';
    banner.type = 'button';
    banner.className = 'noprint';
    banner.style.cssText = 'position:fixed;bottom:48px;right:12px;padding:7px 14px;font-size:12px;font-weight:700;border-radius:99px;border:1px solid #2563eb;background:#eff6ff;color:#1e40af;z-index:9999;box-shadow:0 3px 12px rgba(0,0,0,0.2);font-family:system-ui,-apple-system,sans-serif;cursor:pointer;';
    banner.textContent = '🔄 May bagong update — Click to Refresh';
    banner.title = 'Click to reload and get the latest version';
    banner.addEventListener('click', () => {
      if (typeof location !== 'undefined') location.reload();
    });
    document.body.appendChild(banner);
  }

  function setCloudStatus(state, text) {
    if (typeof document === 'undefined') return;
    const effectiveState = storageFull ? 'offline' : state;
    const effectiveText = storageFull ? 'Browser Storage Full — Backup & Reset needed' : text;
    const headerBadge = document.getElementById('syncBadge');
    const dot = effectiveState === 'online' ? '🟢' : effectiveState === 'syncing' ? '🔄' : '🟠';
    if (headerBadge) {
      headerBadge.dataset.state = effectiveState;
      headerBadge.textContent = `${dot} ${effectiveText}`;
    }

    let floatBadge = document.getElementById('mhcCloudBadge');
    if (!floatBadge && document.body) {
      floatBadge = document.createElement('div');
      floatBadge.id = 'mhcCloudBadge';
      floatBadge.className = 'noprint';
      floatBadge.style.cssText = 'position:fixed;bottom:12px;right:12px;padding:5px 12px;font-size:11.5px;font-weight:700;border-radius:99px;z-index:9999;transition:all 0.25s ease;box-shadow:0 3px 10px rgba(0,0,0,0.18);font-family:system-ui,-apple-system,sans-serif;cursor:pointer;';
      floatBadge.title = 'Click to sync with Cloud Database now';
      floatBadge.addEventListener('click', () => pullFromClouds(false, true));
      document.body.appendChild(floatBadge);
    }
    if (!floatBadge) return;

    if (effectiveState === 'online') {
      floatBadge.style.background = '#ecfdf5';
      floatBadge.style.color = '#065f46';
      floatBadge.style.border = '1px solid #10b981';
      floatBadge.textContent = '🟢 ' + (effectiveText || 'Cloud Live');
    } else if (effectiveState === 'syncing') {
      floatBadge.style.background = '#eff6ff';
      floatBadge.style.color = '#1e40af';
      floatBadge.style.border = '1px solid #60a5fa';
      floatBadge.textContent = '🔄 ' + (effectiveText || 'Syncing...');
    } else {
      floatBadge.style.background = '#fef2f2';
      floatBadge.style.color = '#991b1b';
      floatBadge.style.border = '1px solid #f87171';
      floatBadge.textContent = '🟠 ' + (effectiveText || 'Saved Locally');
    }
  }

  function isRecordDispatched(r) {
    const d = r && r.data;
    const t = d && d.t;
    return Boolean((d && d.stage === 'dispatched') || (t && (t.time2 || t.time3 || t.read2 || t.read3)));
  }

  function mergeRecordSignatures(winner, loser) {
    if (!winner || typeof winner !== 'object' || !loser || typeof loser !== 'object') return winner;
    const wData = winner.data && typeof winner.data === 'object' ? winner.data : null;
    const lData = loser.data && typeof loser.data === 'object' ? loser.data : null;
    if (!wData || !lData) return winner;
    const loserTime = Number(loser.updatedAt || loser.ts || 0);
    const wSg = wData.sg && typeof wData.sg === 'object' ? wData.sg : {};
    const lSg = lData.sg && typeof lData.sg === 'object' ? lData.sg : {};
    const wCleared = wData.sgClearedAt && typeof wData.sgClearedAt === 'object' ? wData.sgClearedAt : {};
    let nextSg = null;
    let nextCleared = null;
    for (const k of ['insp', 'chk', 'ack']) {
      if (!wSg[k] && lSg[k] && Number(wCleared[k] || 0) < loserTime) {
        if (!nextSg) nextSg = { ...wSg };
        nextSg[k] = lSg[k];
        if (wCleared[k]) {
          if (!nextCleared) nextCleared = { ...wCleared };
          delete nextCleared[k];
        }
      }
    }
    const restorePhoto = !wData.ackPhoto && Boolean(lData.ackPhoto) && Number(wData.ackPhotoClearedAt || 0) < loserTime;
    if (!nextSg && !restorePhoto) return winner;
    const nextData = { ...wData };
    if (nextSg) nextData.sg = nextSg;
    if (nextCleared) {
      if (Object.keys(nextCleared).length) nextData.sgClearedAt = nextCleared;
      else delete nextData.sgClearedAt;
    }
    if (restorePhoto) {
      nextData.ackPhoto = lData.ackPhoto;
      if (lData.ackPhotoAt) nextData.ackPhotoAt = lData.ackPhotoAt;
      delete nextData.ackPhotoClearedAt;
    }
    return { ...winner, data: nextData };
  }

  function mergePayloads(localRaw, incomingRaw) {
    const local = localRaw && typeof localRaw === 'object' ? localRaw : {};
    const incoming = incomingRaw && typeof incomingRaw === 'object' ? incomingRaw : {};

    const localDel = Array.isArray(local.deletedIds) ? local.deletedIds.map(String) : [];
    const incDel = Array.isArray(incoming.deletedIds) ? incoming.deletedIds.map(String) : [];
    const delSet = new Set();
    const delList = [];
    for (const id of [...localDel, ...incDel]) {
      if (id && !delSet.has(id)) {
        delSet.add(id);
        delList.push(id);
      }
    }
    const deletedIds = delList.slice(-2000);
    const activeDelSet = new Set(deletedIds);
    const resetAt = Math.max(Number(local.resetAt) || 0, Number(incoming.resetAt) || 0);

    const recordMap = new Map();
    const absorbRecord = (r) => {
      if (!r || !r.id) return;
      const id = String(r.id);
      if (activeDelSet.has(id)) return;
      const recTs = Math.max(Number(r.updatedAt || 0), Number(r.ts || 0));
      if (resetAt > 0 && recTs <= resetAt) return;
      if (!recordMap.has(id)) {
        recordMap.set(id, r);
        return;
      }
      const cur = recordMap.get(id);
      const curTime = Number(cur.updatedAt || cur.ts || 0);
      const nextTime = Number(r.updatedAt || r.ts || 0);
      if (nextTime > curTime) {
        recordMap.set(id, mergeRecordSignatures(r, cur));
      } else if (curTime > nextTime) {
        recordMap.set(id, mergeRecordSignatures(cur, r));
      } else if (!isRecordDispatched(cur) && isRecordDispatched(r)) {
        recordMap.set(id, mergeRecordSignatures(r, cur));
      } else {
        recordMap.set(id, mergeRecordSignatures(cur, r));
      }
    };

    (Array.isArray(local.records) ? local.records : []).forEach(absorbRecord);
    (Array.isArray(incoming.records) ? incoming.records : []).forEach(absorbRecord);

    const records = Array.from(recordMap.values()).sort(
      (a, b) => Number(b.ts || 0) - Number(a.ts || 0) || String(a.id || '').localeCompare(String(b.id || ''))
    );

    const locDoc = local.doc && typeof local.doc === 'object' ? local.doc : null;
    const incDoc = incoming.doc && typeof incoming.doc === 'object' ? incoming.doc : null;
    let doc = locDoc || incDoc || null;
    if (locDoc && incDoc) {
      const locDocTs = Number(locDoc.updatedAt || 0);
      const incDocTs = Number(incDoc.updatedAt || 0);
      if (incDocTs > locDocTs) {
        doc = incDoc;
      } else if (locDocTs > incDocTs) {
        doc = locDoc;
      } else {
        const locLast = Date.parse(local.lastUpdated || 0) || 0;
        const incLast = Date.parse(incoming.lastUpdated || 0) || 0;
        doc = incLast > locLast ? incDoc : locDoc;
      }
    }

    const histMap = new Map();
    for (const h of [
      ...(Array.isArray(local.docHist) ? local.docHist : []),
      ...(Array.isArray(incoming.docHist) ? incoming.docHist : [])
    ]) {
      if (!h || typeof h !== 'object') continue;
      const key = `${h.code || ''}|${h.rev || ''}|${h.revDate || ''}|${h.effDate || ''}|${h.reason || ''}|${h.at || 0}`;
      if (!histMap.has(key)) histMap.set(key, h);
    }
    const docHist = Array.from(histMap.values()).sort((a, b) => Number(a.at || 0) - Number(b.at || 0));

    const locPin = local.qaPin && typeof local.qaPin === 'object' && local.qaPin.hash ? local.qaPin : null;
    const incPin = incoming.qaPin && typeof incoming.qaPin === 'object' && incoming.qaPin.hash ? incoming.qaPin : null;
    let qaPin = locPin || incPin || null;
    if (locPin && incPin) {
      qaPin = Number(incPin.updatedAt || 0) > Number(locPin.updatedAt || 0) ? incPin : locPin;
    }

    const locSigs = local.sigRegistry && typeof local.sigRegistry === 'object' && !Array.isArray(local.sigRegistry) ? local.sigRegistry : {};
    const incSigs = incoming.sigRegistry && typeof incoming.sigRegistry === 'object' && !Array.isArray(incoming.sigRegistry) ? incoming.sigRegistry : {};
    const sigRegistry = {};
    const allSigKeys = Array.from(new Set([...Object.keys(locSigs), ...Object.keys(incSigs)])).sort();
    for (const k of allSigKeys) {
      const a = locSigs[k] && typeof locSigs[k] === 'object' ? locSigs[k] : null;
      const b = incSigs[k] && typeof incSigs[k] === 'object' ? incSigs[k] : null;
      if (a && b) {
        sigRegistry[k] = Number(b.updatedAt || 0) > Number(a.updatedAt || 0) ? b : a;
      } else if (a || b) {
        sigRegistry[k] = a || b;
      }
    }

    const locPers = local.personnelRegistry && typeof local.personnelRegistry === 'object' && !Array.isArray(local.personnelRegistry) ? local.personnelRegistry : {};
    const incPers = incoming.personnelRegistry && typeof incoming.personnelRegistry === 'object' && !Array.isArray(incoming.personnelRegistry) ? incoming.personnelRegistry : {};
    const personnelRegistry = {};
    const allPersKeys = Array.from(new Set([...Object.keys(locPers), ...Object.keys(incPers)])).sort();
    for (const k of allPersKeys) {
      const a = locPers[k] && typeof locPers[k] === 'object' ? locPers[k] : null;
      const b = incPers[k] && typeof incPers[k] === 'object' ? incPers[k] : null;
      if (a && b) {
        personnelRegistry[k] = Number(b.updatedAt || 0) > Number(a.updatedAt || 0) ? b : a;
      } else if (a || b) {
        personnelRegistry[k] = a || b;
      }
    }

    const normSigs = (obj) => {
      if (!obj || typeof obj !== 'object' || Array.isArray(obj)) return {};
      const out = {};
      Object.keys(obj).sort().forEach((k) => {
        const v = obj[k];
        if (!v || typeof v !== 'object') return;
        out[k] = {
          name: String(v.name || ''),
          role: String(v.role || 'insp'),
          sig: String(v.sig || ''),
          updatedAt: Number(v.updatedAt) || 0,
          deleted: Boolean(v.deleted)
        };
      });
      return out;
    };

    const normPers = (obj) => {
      if (!obj || typeof obj !== 'object' || Array.isArray(obj)) return {};
      const out = {};
      Object.keys(obj).sort().forEach((k) => {
        const v = obj[k];
        if (!v || typeof v !== 'object') return;
        out[k] = {
          name: String(v.name || ''),
          role: String(v.role || 'insp'),
          updatedAt: Number(v.updatedAt) || 0,
          deleted: Boolean(v.deleted)
        };
      });
      return out;
    };

    const norm = (p) => {
      const sortedRecords = (Array.isArray(p.records) ? p.records : [])
        .slice()
        .sort((a, b) => Number((b && b.ts) || 0) - Number((a && a.ts) || 0) || String((a && a.id) || '').localeCompare(String((b && b.id) || '')));
      const sortedHist = (Array.isArray(p.docHist) ? p.docHist : [])
        .slice()
        .sort((a, b) => {
          const da = Number((a && a.at) || 0) - Number((b && b.at) || 0);
          if (da !== 0) return da;
          const ka = `${(a && a.code) || ''}|${(a && a.rev) || ''}|${(a && a.revDate) || ''}|${(a && a.effDate) || ''}|${(a && a.reason) || ''}`;
          const kb = `${(b && b.code) || ''}|${(b && b.rev) || ''}|${(b && b.revDate) || ''}|${(b && b.effDate) || ''}|${(b && b.reason) || ''}`;
          return ka.localeCompare(kb);
        });
      const sortedDeleted = Array.from(new Set((Array.isArray(p.deletedIds) ? p.deletedIds : []).map(String))).filter(Boolean).sort();
      return stableStringify({
        records: sortedRecords,
        doc: p.doc && typeof p.doc === 'object' ? p.doc : null,
        docHist: sortedHist,
        deletedIds: sortedDeleted,
        resetAt: Number(p.resetAt) || 0,
        qaPin: p.qaPin && typeof p.qaPin === 'object' && p.qaPin.hash ? { hash: p.qaPin.hash, updatedAt: Number(p.qaPin.updatedAt) || 0 } : null,
        sigRegistry: normSigs(p.sigRegistry),
        personnelRegistry: normPers(p.personnelRegistry)
      });
    };

    const merged = { records, doc, docHist, deletedIds, resetAt, qaPin, sigRegistry, personnelRegistry };
    const mergedJson = norm(merged);
    const changedLocal = mergedJson !== norm(local);
    const needsPush = mergedJson !== norm(incoming);

    return { records, doc, docHist, deletedIds, resetAt, qaPin, sigRegistry, personnelRegistry, changedLocal, needsPush, signature: mergedJson };
  }

  function readLocalPayload() {
    let resetAt = 0;
    if (hasWindow()) {
      try { resetAt = Number(localStorage.getItem(RESET_KEY) || 0) || 0; } catch (_) {}
    }
    return {
      records: readJson(RECORDS_KEY, []),
      doc: readJson(DOC_KEY, null),
      docHist: readJson(HIST_KEY, []),
      deletedIds: readJson(DEL_KEY, []),
      resetAt,
      qaPin: readJson(PIN_KEY, null),
      sigRegistry: readJson(SIG_KEY, {}),
      personnelRegistry: readJson(PERS_KEY, {}),
      lastUpdated: getLocalTimestamp()
    };
  }

  function buildPayload(nowIso, overrideRecords = null) {
    const loc = readLocalPayload();
    const sourceRecords = Array.isArray(overrideRecords)
      ? overrideRecords
      : (Array.isArray(loc.records) ? loc.records : []);
    return {
      records: normalizeRecordsForServer(sourceRecords),
      doc: loc.doc && typeof loc.doc === 'object' ? loc.doc : null,
      docHist: Array.isArray(loc.docHist) ? loc.docHist : [],
      deletedIds: Array.isArray(loc.deletedIds) ? loc.deletedIds : [],
      resetAt: Number(loc.resetAt) || 0,
      qaPin: loc.qaPin && typeof loc.qaPin === 'object' && loc.qaPin.hash ? loc.qaPin : null,
      sigRegistry: loc.sigRegistry && typeof loc.sigRegistry === 'object' && !Array.isArray(loc.sigRegistry) ? loc.sigRegistry : {},
      personnelRegistry: loc.personnelRegistry && typeof loc.personnelRegistry === 'object' && !Array.isArray(loc.personnelRegistry) ? loc.personnelRegistry : {},
      lastUpdated: nowIso || new Date().toISOString()
    };
  }

  function applyMergedToLocal(merged, updatedAtIso) {
    let anyQuotaFail = false;
    const okRec = writeJson(RECORDS_KEY, normalizeRecordsForLocal(merged.records));
    if (!okRec) anyQuotaFail = true;
    if (merged.doc && !writeJson(DOC_KEY, merged.doc)) anyQuotaFail = true;
    if (!writeJson(HIST_KEY, merged.docHist)) anyQuotaFail = true;
    if (!writeJson(DEL_KEY, merged.deletedIds)) anyQuotaFail = true;
    if (hasWindow()) {
      try { localStorage.setItem(RESET_KEY, String(merged.resetAt || 0)); } catch (err) {
        if (isQuotaError(err)) anyQuotaFail = true;
      }
    }
    if (merged.qaPin && !writeJson(PIN_KEY, merged.qaPin)) anyQuotaFail = true;
    if (!writeJson(SIG_KEY, merged.sigRegistry || {})) anyQuotaFail = true;
    if (!writeJson(PERS_KEY, merged.personnelRegistry || {})) anyQuotaFail = true;
    storageFull = anyQuotaFail;
    if (updatedAtIso && okRec) setLocalTimestamp(updatedAtIso);
    if (hasWindow() && typeof window.mhcIssuingApplyCloud === 'function') {
      window.mhcIssuingApplyCloud();
    }
  }

  function schedulePush() {
    lastAutoPushSignature = '';
    setDirty(true);
    const nowIso = new Date().toISOString();
    setLocalTimestamp(nowIso);
    if (pushTimer) clearTimeout(pushTimer);
    pushTimer = setTimeout(() => { pushTimer = null; pushToClouds(nowIso, false); }, DEBOUNCE_MS);
  }

  async function pushToClouds(arg1, isAutoPushArg = false) {
    let explicitIso;
    let isAutoPush = isAutoPushArg;
    let authPinHash = '';
    let qaAction = '';
    let waitIfBusy = false;
    let overrideRecords = null;
    if (arg1 && typeof arg1 === 'object') {
      explicitIso = arg1.explicitIso;
      isAutoPush = Boolean(arg1.isAutoPush);
      authPinHash = arg1.authPinHash ? String(arg1.authPinHash) : '';
      qaAction = arg1.qaAction ? String(arg1.qaAction) : '';
      waitIfBusy = Boolean(arg1.waitIfBusy);
      overrideRecords = Array.isArray(arg1.overrideRecords) ? arg1.overrideRecords : null;
    } else {
      explicitIso = arg1;
    }

    if (!isAutoPush) {
      if (pushTimer) { clearTimeout(pushTimer); pushTimer = null; }
      lastAutoPushSignature = '';
      setDirty(true);
    }
    if (isSyncing && waitIfBusy) {
      await waitForSyncIdle(12000);
    }
    if (isSyncing) {
      pendingPushAfterSync = true;
      return false;
    }
    markSyncStart();
    lastError = null;
    setCloudStatus('syncing', 'Saving to Cloud...');
    const nowIso = explicitIso || new Date().toISOString();
    setLocalTimestamp(nowIso);
    const payload = buildPayload(nowIso, overrideRecords);

    const headers = { 'Content-Type': 'application/json' };
    if (authPinHash) headers['X-QA-Pin-Hash'] = authPinHash;
    if (qaAction) headers['X-QA-Action'] = qaAction;

    let syncOk = false;
    try {
      const res = await fetch(`${getApiBase()}/api/sync`, {
        method: 'POST',
        headers,
        cache: 'no-store',
        body: JSON.stringify(payload)
      });
      if (res.ok) {
        const json = await res.json();
        if (json && json.ok) {
          syncOk = true;
          setDirty(false);
          if (json.appVersion) checkAppVersion(json.appVersion);
          if (typeof json.rev === 'number' && json.rev > 0) lastServerRev = json.rev;
          if (json.updatedAt) lastServerUpdatedAt = json.updatedAt;
          if (json.data) {
            const incoming = {
              ...json.data,
              records: normalizeRecordsForLocal(json.data.records)
            };
            if (!incoming.lastUpdated && json.updatedAt) {
              incoming.lastUpdated = json.updatedAt;
            }
            const merged = mergePayloads(readLocalPayload(), incoming);
            if (merged.changedLocal) {
              applyMergedToLocal(merged, json.updatedAt || incoming.lastUpdated);
            }
            lastAutoPushSignature = merged.signature;
          }
        } else {
          lastError = { status: res.status, error: (json && json.error) || 'Sync push rejected' };
          console.warn('[MHC Issuing] D1 sync push response error:', json);
        }
      } else {
        let errText = `HTTP ${res.status}`;
        try {
          const errJson = await res.json();
          if (errJson && errJson.error) errText = errJson.error;
        } catch (_) {}
        lastError = { status: res.status, error: errText };
        console.warn('[MHC Issuing] D1 sync push HTTP error:', res.status, errText);
      }
    } catch (e) {
      lastError = { status: 0, error: (e && e.message) || 'Network error' };
      console.warn('[MHC Issuing] D1 sync push exception:', e);
    }

    if (syncOk) {
      setCloudStatus('online', onlineLabel());
    } else if (lastError && lastError.status === 403 && authPinHash) {
      setDirty(false);
      setCloudStatus('online', onlineLabel());
    } else if (lastError && lastError.status === 403) {
      setDirty(true);
      setCloudStatus('offline', 'Sync Retry Needed');
    } else {
      setDirty(true);
      setCloudStatus('offline', 'Pending Sync (Retrying...)');
    }
    markSyncEnd();
    if (pendingPushAfterSync) {
      pendingPushAfterSync = false;
      schedulePush();
    }
    return syncOk;
  }

  async function pullFromClouds(silent = true, forceFull = false) {
    if (isSyncing) return false;
    markSyncStart();
    if (!silent) setCloudStatus('syncing', 'Syncing...');

    const local = readLocalPayload();
    const dirty = isDirty();
    let connected = false;
    let incoming = null;
    let shouldPushAfter = false;
    let autoPushSig = '';

    try {
      if (!forceFull && !dirty && lastServerRev > 0) {
        const metaRes = await fetch(`${getApiBase()}/api/sync/meta`, {
          method: 'GET',
          cache: 'no-store'
        });
        if (metaRes.ok) {
          const metaJson = await metaRes.json();
          if (metaJson && metaJson.appVersion) checkAppVersion(metaJson.appVersion);
          if (
            metaJson &&
            metaJson.ok &&
            Number(metaJson.rev) === lastServerRev &&
            sameIsoTimestamp(metaJson.updatedAt, lastServerUpdatedAt)
          ) {
            setCloudStatus('online', onlineLabel());
            markSyncEnd();
            if (pendingPushAfterSync) {
              pendingPushAfterSync = false;
              schedulePush();
            }
            return true;
          }
        }
      }

      const res = await fetch(`${getApiBase()}/api/sync`, {
        method: 'GET',
        cache: 'no-store'
      });
      if (res.ok) {
        const json = await res.json();
        if (json && json.ok) {
          connected = true;
          if (json.appVersion) checkAppVersion(json.appVersion);
          if (typeof json.rev === 'number' && json.rev > 0) lastServerRev = json.rev;
          if (json.updatedAt) lastServerUpdatedAt = json.updatedAt;
          if (json.data) {
            incoming = {
              ...json.data,
              records: normalizeRecordsForLocal(json.data.records)
            };
            if (!incoming.lastUpdated && json.updatedAt) {
              incoming.lastUpdated = json.updatedAt;
            }
          }
        }
      } else {
        console.warn('[MHC Issuing] D1 sync pull HTTP error:', res.status);
      }
    } catch (e) {
      console.warn('[MHC Issuing] D1 sync pull warning:', e);
    }

    if (incoming) {
      const merged = mergePayloads(local, incoming);
      if (merged.changedLocal) {
        applyMergedToLocal(merged, incoming.lastUpdated);
        if (!dirty && typeof window !== 'undefined' && typeof window.toast === 'function') {
          window.toast(`🔄 Cloud updated (${merged.records.length} records)`, 2000);
        }
      }
      if (dirty || (merged.needsPush && merged.signature !== lastAutoPushSignature)) {
        shouldPushAfter = true;
        autoPushSig = merged.signature;
      }
    } else if (
      connected &&
      (local.records.length ||
        local.doc ||
        local.docHist.length ||
        local.resetAt > 0 ||
        local.qaPin ||
        Object.keys(local.sigRegistry || {}).length ||
        Object.keys(local.personnelRegistry || {}).length)
    ) {
      shouldPushAfter = true;
      autoPushSig = '';
    }

    setCloudStatus(
      connected ? (dirty || shouldPushAfter ? 'syncing' : 'online') : 'offline',
      connected ? (dirty || shouldPushAfter ? 'Syncing...' : onlineLabel()) : 'Saved Locally'
    );
    markSyncEnd();

    if (shouldPushAfter) {
      const pushed = await pushToClouds(undefined, true);
      if (pushed && autoPushSig) {
        lastAutoPushSignature = autoPushSig;
      }
    } else if (pendingPushAfterSync) {
      pendingPushAfterSync = false;
      schedulePush();
    }
    return connected;
  }

  function recordActivity() {
    const now = Date.now();
    if (now - lastActivityAt > 5000) {
      lastActivityAt = now;
    }
  }

  function scheduleNextPoll() {
    if (pollTimer) clearTimeout(pollTimer);
    const isIdle = Date.now() - lastActivityAt >= IDLE_THRESHOLD_MS;
    const delay = isIdle ? IDLE_POLL_MS : ACTIVE_POLL_MS;
    pollTimer = setTimeout(async () => {
      if (typeof document !== 'undefined' && !document.hidden) {
        await pullFromClouds(true, false);
      }
      scheduleNextPoll();
    }, delay);
  }

  const api = {
    appVersion: APP_VERSION,
    push: schedulePush,
    pushNow: pushToClouds,
    pull: (silent = false) => pullFromClouds(silent, true),
    getLastError: () => lastError,
    mergePayloads,
    sameIsoTimestamp
  };

  if (typeof window !== 'undefined') {
    window.mhcIssuingSync = api;
    ['pointerdown', 'keydown', 'input', 'touchstart'].forEach((evt) => {
      document.addEventListener(evt, recordActivity, { passive: true });
    });
    setTimeout(async () => {
      await pullFromClouds(true, true);
      scheduleNextPoll();
    }, 200);
    document.addEventListener('visibilitychange', () => {
      if (!document.hidden) {
        recordActivity();
        pullFromClouds(true, false);
        scheduleNextPoll();
      }
    });
    window.addEventListener('focus', () => {
      recordActivity();
      pullFromClouds(true, false);
    });
    window.addEventListener('online', () => {
      pullFromClouds(true, false);
    });
    window.addEventListener('storage', (e) => {
      if (e && e.key && e.key.startsWith('qac032_04_') && typeof window.mhcIssuingApplyCloud === 'function') {
        window.mhcIssuingApplyCloud();
      }
    });
  }
  if (typeof module !== 'undefined' && module.exports) {
    module.exports = api;
  }
})();
