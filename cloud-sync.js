/**
 * May Harvest Corporation - Issuing & Receiving Inspection Checklist (QAC032-04)
 * Supabase Cloud DB (Realtime) + localStorage Offline Backup
 * Isolated Room: mhc_issuing_receiving_checklist (in public.party_sync)
 */
(function () {
  'use strict';

  const RECORDS_KEY = 'qac032_04_records';
  const DOC_KEY = 'qac032_04_doc';
  const HIST_KEY = 'qac032_04_dochist';
  const DEL_KEY = 'qac032_04_deleted';
  const RESET_KEY = 'qac032_04_reset_at';
  const PIN_KEY = 'qac032_04_qa_pin';
  const SIG_KEY = 'qac032_04_sig_registry';
  const PERS_KEY = 'qac032_04_personnel_registry';
  const META_KEY = 'qac032_04_sync_meta';

  const SUPABASE_URL = 'https://zzwouavtmikgcjbgxuxm.supabase.co';
  const SUPABASE_KEY = 'sb_publishable_pdOL4bc_XIcdef9_RFGnsQ_LZsi9SBF';
  const SUPABASE_ROOM = 'mhc_issuing_receiving_checklist';
  const SYNC_INTERVAL_MS = 60000;
  const DEBOUNCE_MS = 450;

  let supabaseClient = null;
  let isSyncing = false;
  let pushTimer = null;
  let realtimePullTimer = null;
  let lastServerUpdatedAt = '';
  let lastAutoPushSignature = '';
  let lastPushCompletedAt = 0;
  let pendingPushAfterSync = false;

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

  function initSupabase() {
    if (!hasWindow()) return;
    try {
      if (window.supabase && window.supabase.createClient) {
        supabaseClient = window.supabase.createClient(SUPABASE_URL, SUPABASE_KEY);
      }
    } catch (e) {
      console.warn('[MHC Issuing] Supabase init warning:', e);
    }
  }

  function setupRealtimeListener() {
    if (!supabaseClient || !supabaseClient.channel) return;
    try {
      supabaseClient
        .channel('mhc_issuing_receiving_realtime')
        .on('postgres_changes', {
          event: '*',
          schema: 'public',
          table: 'party_sync',
          filter: `room=eq.${SUPABASE_ROOM}`
        }, (evt) => {
          const incomingUpdatedAt = evt && evt.new && evt.new.updated_at;
          if (incomingUpdatedAt && sameIsoTimestamp(incomingUpdatedAt, lastServerUpdatedAt)) {
            return;
          }
          if (!incomingUpdatedAt && Date.now() - lastPushCompletedAt < 2000) {
            return;
          }
          if (realtimePullTimer) clearTimeout(realtimePullTimer);
          realtimePullTimer = setTimeout(() => {
            realtimePullTimer = null;
            pullFromClouds(true, true);
          }, 300);
        })
        .subscribe();
    } catch (e) {
      console.warn('[MHC Issuing] Realtime subscribe warning:', e);
    }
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

  function writeJson(key, value) {
    if (!hasWindow()) return;
    try {
      localStorage.setItem(key, JSON.stringify(value));
    } catch (_) {}
  }

  function getLocalTimestamp() {
    const m = readJson(META_KEY, {});
    return (m && m.lastUpdated) || '';
  }

  function setLocalTimestamp(iso) {
    writeJson(META_KEY, { lastUpdated: iso });
  }

  function setCloudStatus(state, text) {
    if (typeof document === 'undefined') return;
    const headerBadge = document.getElementById('syncBadge');
    const dot = state === 'online' ? '🟢' : state === 'syncing' ? '🔄' : '🟠';
    if (headerBadge) {
      headerBadge.dataset.state = state;
      headerBadge.textContent = `${dot} ${text}`;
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

    if (state === 'online') {
      floatBadge.style.background = '#ecfdf5';
      floatBadge.style.color = '#065f46';
      floatBadge.style.border = '1px solid #10b981';
      floatBadge.textContent = '🟢 ' + (text || 'Cloud Live');
    } else if (state === 'syncing') {
      floatBadge.style.background = '#eff6ff';
      floatBadge.style.color = '#1e40af';
      floatBadge.style.border = '1px solid #60a5fa';
      floatBadge.textContent = '🔄 ' + (text || 'Syncing...');
    } else {
      floatBadge.style.background = '#fef2f2';
      floatBadge.style.color = '#991b1b';
      floatBadge.style.border = '1px solid #f87171';
      floatBadge.textContent = '🟠 ' + (text || 'Saved Locally');
    }
  }

  function isRecordDispatched(r) {
    const t = r && r.data && r.data.t;
    return Boolean(t && (t.time2 || t.time3 || t.read2 || t.read3));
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
        recordMap.set(id, r);
      } else if (nextTime === curTime && !isRecordDispatched(cur) && isRecordDispatched(r)) {
        recordMap.set(id, r);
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

  function buildPayload(nowIso) {
    const loc = readLocalPayload();
    return {
      records: Array.isArray(loc.records) ? loc.records : [],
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

  function schedulePush() {
    lastAutoPushSignature = '';
    const nowIso = new Date().toISOString();
    setLocalTimestamp(nowIso);
    if (pushTimer) clearTimeout(pushTimer);
    pushTimer = setTimeout(() => pushToClouds(nowIso, false), DEBOUNCE_MS);
  }

  async function pushToClouds(explicitIso, isAutoPush = false) {
    if (!isAutoPush) lastAutoPushSignature = '';
    if (isSyncing) {
      pendingPushAfterSync = true;
      return false;
    }
    isSyncing = true;
    setCloudStatus('syncing', 'Saving to Cloud...');
    const nowIso = explicitIso || new Date().toISOString();
    setLocalTimestamp(nowIso);
    const payload = buildPayload(nowIso);

    let supaOk = false;
    if (supabaseClient) {
      try {
        const { error } = await supabaseClient.from('party_sync').upsert({
          room: SUPABASE_ROOM,
          data: payload,
          updated_at: nowIso
        });
        if (!error) {
          supaOk = true;
          lastServerUpdatedAt = nowIso;
          lastPushCompletedAt = Date.now();
        }
        else console.warn('[MHC Issuing] Supabase push error:', error);
      } catch (e) {
        console.warn('[MHC Issuing] Supabase push exception:', e);
      }
    }

    if (supaOk) {
      setCloudStatus('online', 'Cloud Live');
    } else {
      setCloudStatus('offline', 'Saved Locally');
    }
    isSyncing = false;
    if (pendingPushAfterSync) {
      pendingPushAfterSync = false;
      schedulePush();
    }
    return supaOk;
  }

  async function pullFromClouds(silent = true, forceFull = false) {
    if (isSyncing) return false;
    isSyncing = true;
    if (!silent) setCloudStatus('syncing', 'Syncing...');

    const local = readLocalPayload();
    let connected = false;
    let incoming = null;
    let shouldPushAfter = false;
    let autoPushSig = '';

    if (supabaseClient) {
      try {
        if (!forceFull && lastServerUpdatedAt) {
          const { data: metaRows, error: metaErr } = await supabaseClient
            .from('party_sync')
            .select('updated_at')
            .eq('room', SUPABASE_ROOM)
            .limit(1);
          if (!metaErr && metaRows && metaRows.length && sameIsoTimestamp(metaRows[0].updated_at, lastServerUpdatedAt)) {
            setCloudStatus('online', 'Cloud Live');
            isSyncing = false;
            if (pendingPushAfterSync) {
              pendingPushAfterSync = false;
              schedulePush();
            }
            return true;
          }
        }

        const { data: rows, error } = await supabaseClient
          .from('party_sync')
          .select('data, updated_at')
          .eq('room', SUPABASE_ROOM)
          .limit(1);

        if (!error) {
          connected = true;
          if (rows && rows.length) {
            if (rows[0].updated_at) lastServerUpdatedAt = rows[0].updated_at;
            if (rows[0].data) {
              incoming = rows[0].data;
              if (!incoming.lastUpdated && rows[0].updated_at) {
                incoming.lastUpdated = rows[0].updated_at;
              }
            }
          }
        }
      } catch (e) {
        console.warn('[MHC Issuing] Supabase pull warning:', e);
      }
    }

    if (incoming) {
      const merged = mergePayloads(local, incoming);
      if (merged.changedLocal) {
        writeJson(RECORDS_KEY, merged.records);
        if (merged.doc) writeJson(DOC_KEY, merged.doc);
        writeJson(HIST_KEY, merged.docHist);
        writeJson(DEL_KEY, merged.deletedIds);
        if (hasWindow()) {
          try { localStorage.setItem(RESET_KEY, String(merged.resetAt || 0)); } catch (_) {}
        }
        if (merged.qaPin) writeJson(PIN_KEY, merged.qaPin);
        writeJson(SIG_KEY, merged.sigRegistry || {});
        writeJson(PERS_KEY, merged.personnelRegistry || {});
        if (incoming.lastUpdated) setLocalTimestamp(incoming.lastUpdated);
        if (hasWindow() && typeof window.mhcIssuingApplyCloud === 'function') {
          window.mhcIssuingApplyCloud();
        }
      }
      if (merged.needsPush && merged.signature !== lastAutoPushSignature) {
        shouldPushAfter = true;
        autoPushSig = merged.signature;
      }
    } else if (connected && (local.records.length || local.doc || local.docHist.length || local.resetAt > 0 || local.qaPin || Object.keys(local.sigRegistry || {}).length || Object.keys(local.personnelRegistry || {}).length)) {
      shouldPushAfter = true;
      autoPushSig = '';
    }

    setCloudStatus(connected ? 'online' : 'offline', connected ? 'Cloud Live' : 'Saved Locally');
    isSyncing = false;

    if (shouldPushAfter) {
      if (autoPushSig) lastAutoPushSignature = autoPushSig;
      await pushToClouds(undefined, true);
    } else if (pendingPushAfterSync) {
      pendingPushAfterSync = false;
      schedulePush();
    }
    return connected;
  }

  const api = {
    push: schedulePush,
    pushNow: pushToClouds,
    pull: (silent = false) => pullFromClouds(silent, true),
    mergePayloads,
    sameIsoTimestamp
  };

  if (typeof window !== 'undefined') {
    window.mhcIssuingSync = api;
    initSupabase();
    setupRealtimeListener();
    setTimeout(() => pullFromClouds(true, true), 300);
    setInterval(() => {
      if (!document.hidden) pullFromClouds(true, false);
    }, SYNC_INTERVAL_MS);
    document.addEventListener('visibilitychange', () => {
      if (!document.hidden) pullFromClouds(true, false);
    });
  }
  if (typeof module !== 'undefined' && module.exports) {
    module.exports = api;
  }
})();
