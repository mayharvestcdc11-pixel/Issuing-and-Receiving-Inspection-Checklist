/**
 * May Harvest Corporation - Issuing & Receiving Inspection Checklist (QAC032-04)
 * Cloudflare Worker API backed by Cloudflare D1 (mhc-issuing-receiving-db)
 * Features: photo offloading, soft-delete archive, server-side QA PIN guard, appVersion
 */

const APP_VERSION = '2026-12-30.6';
const WORKER_ORIGIN = 'https://issuing-and-receiving-inspection-checklist.mayharvestcdc11.workers.dev';
const DEFAULT_QA_PIN = 'QA2026';
const MAX_DELETED_IDS = 2000;
const BATCH_CHUNK_SIZE = 50;

const PHOTO_ID_RE = /^p_[a-f0-9]{16,64}$/;
const DATA_IMAGE_RE = /^data:(image\/(?:jpeg|jpg|png|webp));base64,([A-Za-z0-9+/=\s]+)$/i;

const CORS_HEADERS = {
  'Access-Control-Allow-Origin': '*',
  'Access-Control-Allow-Methods': 'GET, POST, OPTIONS',
  'Access-Control-Allow-Headers': 'Content-Type, X-QA-Pin-Hash, X-QA-Action',
};

let cachedDefaultPinHash = null;

function jsonResponse(body, status = 200) {
  return new Response(JSON.stringify(body), {
    status,
    headers: {
      'Content-Type': 'application/json; charset=utf-8',
      'Cache-Control': 'no-store',
      ...CORS_HEADERS,
    },
  });
}

async function sha256Hex(str) {
  const bytes = new TextEncoder().encode(String(str || ''));
  const digest = await crypto.subtle.digest('SHA-256', bytes);
  return Array.from(new Uint8Array(digest))
    .map((b) => b.toString(16).padStart(2, '0'))
    .join('');
}

async function getDefaultPinHash() {
  if (!cachedDefaultPinHash) {
    cachedDefaultPinHash = await sha256Hex(DEFAULT_QA_PIN);
  }
  return cachedDefaultPinHash;
}

export function timingSafeEqualHex(a, b) {
  if (typeof a !== 'string' || typeof b !== 'string') return false;
  const na = a.trim().toLowerCase();
  const nb = b.trim().toLowerCase();
  if (!na || !nb || na.length !== nb.length) return false;
  if (!/^[a-f0-9]+$/.test(na) || !/^[a-f0-9]+$/.test(nb)) return false;
  let diff = 0;
  for (let i = 0; i < na.length; i++) {
    diff |= na.charCodeAt(i) ^ nb.charCodeAt(i);
  }
  return diff === 0;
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

function normSigs(obj) {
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
      deleted: Boolean(v.deleted),
    };
  });
  return out;
}

function normPers(obj) {
  if (!obj || typeof obj !== 'object' || Array.isArray(obj)) return {};
  const out = {};
  Object.keys(obj).sort().forEach((k) => {
    const v = obj[k];
    if (!v || typeof v !== 'object') return;
    out[k] = {
      name: String(v.name || ''),
      role: String(v.role || 'insp'),
      updatedAt: Number(v.updatedAt) || 0,
      deleted: Boolean(v.deleted),
    };
  });
  return out;
}

function normalizePayloadSignature(p) {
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
    personnelRegistry: normPers(p.personnelRegistry),
  });
}

export function mergePayloads(localRaw, incomingRaw) {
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
  const deletedIds = delList.slice(-MAX_DELETED_IDS);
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
    ...(Array.isArray(incoming.docHist) ? incoming.docHist : []),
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

  const merged = { records, doc, docHist, deletedIds, resetAt, qaPin, sigRegistry, personnelRegistry };
  const mergedJson = normalizePayloadSignature(merged);
  const changedLocal = mergedJson !== normalizePayloadSignature(local);
  const needsPush = mergedJson !== normalizePayloadSignature(incoming);

  return {
    ...merged,
    changedLocal,
    needsPush,
    signature: mergedJson,
  };
}

function safeJsonParse(raw, fallback) {
  try {
    const parsed = JSON.parse(raw);
    return parsed == null ? fallback : parsed;
  } catch (_) {
    return fallback;
  }
}

function parseSyncVersion(row) {
  if (!row || !row.value_json) {
    return { rev: 1, updatedAt: '1970-01-01T00:00:00.000Z' };
  }
  const parsed = safeJsonParse(row.value_json, null);
  if (!parsed || typeof parsed !== 'object') {
    return { rev: 1, updatedAt: String(row.updated_at || '1970-01-01T00:00:00.000Z') };
  }
  return {
    rev: Number(parsed.rev) || 1,
    updatedAt: String(parsed.updatedAt || row.updated_at || '1970-01-01T00:00:00.000Z'),
  };
}

async function readSyncMeta(db) {
  const row = await db
    .prepare('SELECT value_json, updated_at FROM app_meta WHERE meta_key = ?')
    .bind('syncVersion')
    .first();
  return parseSyncVersion(row);
}

async function readFullState(db) {
  const [metaRes, recRes, delRes, sigRes, persRes] = await db.batch([
    db.prepare('SELECT meta_key, value_json, updated_at FROM app_meta'),
    db.prepare('SELECT id, ts, updated_at, payload_json FROM inspection_records ORDER BY ts DESC, id ASC'),
    db.prepare('SELECT id, deleted_at FROM deleted_records ORDER BY deleted_at ASC, id ASC'),
    db.prepare('SELECT reg_key, updated_at, payload_json FROM sig_registry ORDER BY reg_key ASC'),
    db.prepare('SELECT reg_key, updated_at, payload_json FROM personnel_registry ORDER BY reg_key ASC'),
  ]);

  const metaRows = (metaRes && metaRes.results) || [];
  const metaMap = new Map();
  for (const row of metaRows) {
    metaMap.set(row.meta_key, row);
  }
  const syncVersion = parseSyncVersion(metaMap.get('syncVersion'));

  const doc = metaMap.has('doc') ? safeJsonParse(metaMap.get('doc').value_json, null) : null;
  const docHist = metaMap.has('docHist') ? safeJsonParse(metaMap.get('docHist').value_json, []) : [];
  const resetAtVal = metaMap.has('resetAt') ? safeJsonParse(metaMap.get('resetAt').value_json, 0) : 0;
  const qaPin = metaMap.has('qaPin') ? safeJsonParse(metaMap.get('qaPin').value_json, null) : null;

  const existingRecords = new Map();
  const existingRecordObjs = new Map();
  const records = [];
  for (const row of (recRes && recRes.results) || []) {
    const parsed = safeJsonParse(row.payload_json, null);
    if (parsed && parsed.id) {
      const id = String(parsed.id);
      records.push(parsed);
      existingRecords.set(id, stableStringify(parsed));
      existingRecordObjs.set(id, parsed);
    }
  }

  const deletedRows = (delRes && delRes.results) || [];
  const deletedIds = deletedRows.map((row) => String(row.id)).filter(Boolean);
  const existingDeletedSet = new Set(deletedIds);

  const existingSigs = new Map();
  const sigRegistry = {};
  for (const row of (sigRes && sigRes.results) || []) {
    const parsed = safeJsonParse(row.payload_json, null);
    if (parsed && typeof parsed === 'object') {
      sigRegistry[row.reg_key] = parsed;
      existingSigs.set(row.reg_key, stableStringify(parsed));
    }
  }

  const existingPers = new Map();
  const personnelRegistry = {};
  for (const row of (persRes && persRes.results) || []) {
    const parsed = safeJsonParse(row.payload_json, null);
    if (parsed && typeof parsed === 'object') {
      personnelRegistry[row.reg_key] = parsed;
      existingPers.set(row.reg_key, stableStringify(parsed));
    }
  }

  const state = {
    records,
    doc: doc && typeof doc === 'object' ? doc : null,
    docHist: Array.isArray(docHist) ? docHist : [],
    deletedIds,
    resetAt: Number(resetAtVal) || 0,
    qaPin: qaPin && typeof qaPin === 'object' && qaPin.hash ? qaPin : null,
    sigRegistry,
    personnelRegistry,
    lastUpdated: syncVersion.updatedAt,
  };

  return {
    syncVersion,
    state,
    existingRecords,
    existingRecordObjs,
    existingDeletedSet,
    deletedRows,
    existingSigs,
    existingPers,
    metaMap,
  };
}

async function offloadIncomingPhotos(records, db, nowMs) {
  const photoStatements = [];
  if (!Array.isArray(records)) {
    return { records: [], photoStatements };
  }
  const prefix = WORKER_ORIGIN + '/api/photos/';
  const nextRecords = [];
  for (const r of records) {
    if (!r || typeof r !== 'object' || !r.data || typeof r.data !== 'object') {
      nextRecords.push(r);
      continue;
    }
    const ackPhoto = r.data.ackPhoto;
    if (typeof ackPhoto !== 'string' || !ackPhoto) {
      nextRecords.push(r);
      continue;
    }
    if (ackPhoto.startsWith(prefix)) {
      nextRecords.push({
        ...r,
        data: {
          ...r.data,
          ackPhoto: '/api/photos/' + ackPhoto.slice(prefix.length),
        },
      });
      continue;
    }
    if (ackPhoto.startsWith('data:image/')) {
      const m = DATA_IMAGE_RE.exec(ackPhoto);
      if (m) {
        const mimeType = m[1].toLowerCase() === 'image/jpg' ? 'image/jpeg' : m[1].toLowerCase();
        const cleanB64 = m[2].replace(/\s+/g, '');
        const hashHex = await sha256Hex(cleanB64);
        const photoId = 'p_' + hashHex.slice(0, 24);
        photoStatements.push(
          db.prepare(
            `INSERT OR IGNORE INTO record_photos (photo_id, record_id, mime_type, data_base64, updated_at)
             VALUES (?, ?, ?, ?, ?)`
          ).bind(photoId, String(r.id || ''), mimeType, cleanB64, nowMs)
        );
        nextRecords.push({
          ...r,
          data: {
            ...r.data,
            ackPhoto: '/api/photos/' + photoId,
          },
        });
        continue;
      }
    }
    nextRecords.push(r);
  }
  return { records: nextRecords, photoStatements };
}

async function runBatchChunks(db, statements) {
  for (let i = 0; i < statements.length; i += BATCH_CHUNK_SIZE) {
    const chunk = statements.slice(i, i + BATCH_CHUNK_SIZE);
    if (chunk.length > 0) {
      await db.batch(chunk);
    }
  }
}

async function handleApiRequest(request, env, url) {
  if (request.method === 'OPTIONS') {
    return new Response(null, { status: 204, headers: CORS_HEADERS });
  }

  if (url.pathname === '/api/health' && request.method === 'GET') {
    await env.DB.prepare('SELECT 1 AS ok').first();
    return jsonResponse({ ok: true, db: 'd1', appVersion: APP_VERSION });
  }

  if (url.pathname.startsWith('/api/photos/') && request.method === 'GET') {
    const photoId = decodeURIComponent(url.pathname.slice('/api/photos/'.length)).trim();
    if (!PHOTO_ID_RE.test(photoId)) {
      return jsonResponse({ ok: false, error: 'Invalid photo id' }, 400);
    }
    const row = await env.DB
      .prepare('SELECT mime_type, data_base64 FROM record_photos WHERE photo_id = ?')
      .bind(photoId)
      .first();
    if (!row || !row.data_base64) {
      return jsonResponse({ ok: false, error: 'Photo not found' }, 404);
    }
    const binaryStr = atob(row.data_base64);
    const bytes = new Uint8Array(binaryStr.length);
    for (let i = 0; i < binaryStr.length; i++) {
      bytes[i] = binaryStr.charCodeAt(i);
    }
    return new Response(bytes, {
      status: 200,
      headers: {
        'Content-Type': row.mime_type || 'image/jpeg',
        'Cache-Control': 'public, max-age=31536000, immutable',
        ...CORS_HEADERS,
      },
    });
  }

  if (url.pathname === '/api/sync/meta' && request.method === 'GET') {
    const meta = await readSyncMeta(env.DB);
    return jsonResponse({
      ok: true,
      rev: meta.rev,
      updatedAt: meta.updatedAt,
      appVersion: APP_VERSION,
    });
  }

  if (url.pathname === '/api/sync' && request.method === 'GET') {
    const snapshot = await readFullState(env.DB);
    return jsonResponse({
      ok: true,
      rev: snapshot.syncVersion.rev,
      updatedAt: snapshot.syncVersion.updatedAt,
      appVersion: APP_VERSION,
      data: snapshot.state,
    });
  }

  if (url.pathname === '/api/sync' && request.method === 'POST') {
    let incoming;
    try {
      incoming = await request.json();
    } catch (_) {
      return jsonResponse({ ok: false, error: 'Invalid JSON payload' }, 400);
    }
    if (!incoming || typeof incoming !== 'object' || Array.isArray(incoming)) {
      return jsonResponse({ ok: false, error: 'Payload must be a JSON object' }, 400);
    }

    const providedHash = String(request.headers.get('X-QA-Pin-Hash') || incoming._qaAuthHash || '').trim();
    const qaAction = String(request.headers.get('X-QA-Action') || '').trim();
    delete incoming._qaAuthHash;

    const nowIso = new Date().toISOString();
    const nowMs = Date.now();
    const snapshot = await readFullState(env.DB);
    const serverPinHash = snapshot.state.qaPin && snapshot.state.qaPin.hash ? String(snapshot.state.qaPin.hash) : '';
    const expectedHash = serverPinHash || (await getDefaultPinHash());
    const isQaAuthorized = timingSafeEqualHex(providedHash, expectedHash);

    // Explicit QA action from UI (Reset / PIN Change / Unlock) must pass PIN verification strictly
    if (qaAction && !isQaAuthorized) {
      console.warn(JSON.stringify({ event: 'qa_action_rejected', path: url.pathname, qaAction }));
      return jsonResponse({ ok: false, error: 'Admin / QA PIN verification required on server' }, 403);
    }

    // Offload data:image/... photos into record_photos
    const { records: normalizedIncomingRecords, photoStatements } = await offloadIncomingPhotos(
      incoming.records,
      env.DB,
      nowMs
    );
    const normalizedIncoming = {
      ...incoming,
      records: normalizedIncomingRecords,
    };

    // Detect if raw request attempts any QA-privileged mutation
    const rawMerged = mergePayloads(snapshot.state, normalizedIncoming);
    const rawMergedRecordMap = new Map();
    for (const r of rawMerged.records) {
      rawMergedRecordMap.set(String(r.id), r);
    }
    const rawRemovedServerRecords = [];
    for (const [existingId, serverRec] of snapshot.existingRecordObjs.entries()) {
      if (!rawMergedRecordMap.has(existingId)) {
        rawRemovedServerRecords.push(serverRec);
      }
    }
    const resetAtIncreased = Number(incoming.resetAt || 0) > Number(snapshot.state.resetAt || 0);
    const rawMergedPinHash = rawMerged.qaPin && rawMerged.qaPin.hash ? String(rawMerged.qaPin.hash) : '';
    const qaPinChanged = Boolean(incoming.qaPin && incoming.qaPin.hash && rawMergedPinHash !== serverPinHash);
    const deletedLockedRecord = rawRemovedServerRecords.some((r) => Boolean(r && r.data && r.data.locked === true));
    const bulkDelete = rawRemovedServerRecords.length > 1;
    let unlockedLockedRecord = false;
    for (const [existingId, serverRec] of snapshot.existingRecordObjs.entries()) {
      if (serverRec && serverRec.data && serverRec.data.locked === true) {
        const mergedRec = rawMergedRecordMap.get(existingId);
        if (mergedRec && (!mergedRec.data || mergedRec.data.locked !== true)) {
          unlockedLockedRecord = true;
          break;
        }
      }
    }
    const attemptedPrivileged =
      resetAtIncreased || qaPinChanged || deletedLockedRecord || bulkDelete || unlockedLockedRecord;

    // If not QA-authorized, sanitize privileged fields so stale client state NEVER blocks normal saves
    let effectiveIncoming = normalizedIncoming;
    if (!isQaAuthorized && attemptedPrivileged) {
      const sanitizedResetAt = Math.min(Number(incoming.resetAt || 0), Number(snapshot.state.resetAt || 0));
      const sanitizedQaPin = snapshot.state.qaPin;
      const sanitizedRecords = normalizedIncomingRecords.map((r) => {
        if (!r || !r.id) return r;
        const serverRec = snapshot.existingRecordObjs.get(String(r.id));
        if (serverRec && serverRec.data && serverRec.data.locked === true && (!r.data || r.data.locked !== true)) {
          return serverRec;
        }
        return r;
      });
      const protectedDelIds = new Set();
      if (bulkDelete) {
        for (const rem of rawRemovedServerRecords) {
          if (rem && rem.id) protectedDelIds.add(String(rem.id));
        }
      }
      for (const rem of rawRemovedServerRecords) {
        if (rem && rem.id && rem.data && rem.data.locked === true) {
          protectedDelIds.add(String(rem.id));
        }
      }
      const sanitizedDeletedIds = (Array.isArray(incoming.deletedIds) ? incoming.deletedIds : [])
        .map(String)
        .filter((id) => !protectedDelIds.has(id));

      effectiveIncoming = {
        ...normalizedIncoming,
        resetAt: sanitizedResetAt,
        qaPin: sanitizedQaPin,
        records: sanitizedRecords,
        deletedIds: sanitizedDeletedIds,
      };
      console.warn(JSON.stringify({
        event: 'qa_privileged_sanitized',
        path: url.pathname,
        resetAtIncreased,
        qaPinChanged,
        deletedLockedRecord,
        bulkDelete,
        unlockedLockedRecord,
      }));
    }

    const merged = isQaAuthorized || !attemptedPrivileged
      ? rawMerged
      : mergePayloads(snapshot.state, effectiveIncoming);

    const mergedRecordMap = new Map();
    for (const r of merged.records) {
      mergedRecordMap.set(String(r.id), r);
    }
    const removedServerRecords = [];
    for (const [existingId, serverRec] of snapshot.existingRecordObjs.entries()) {
      if (!mergedRecordMap.has(existingId)) {
        removedServerRecords.push(serverRec);
      }
    }

    const statements = [];

    // 1. Diff inspection_records (upsert changed, archive + delete removed)
    for (const r of merged.records) {
      const id = String(r.id);
      const nextSig = stableStringify(r);
      const prevSig = snapshot.existingRecords.get(id);
      if (prevSig !== nextSig) {
        statements.push(
          env.DB.prepare(
            `INSERT INTO inspection_records (id, ts, updated_at, payload_json)
             VALUES (?, ?, ?, ?)
             ON CONFLICT(id) DO UPDATE SET
               ts = excluded.ts,
               updated_at = excluded.updated_at,
               payload_json = excluded.payload_json`
          ).bind(id, Number(r.ts) || 0, Number(r.updatedAt || r.ts) || 0, JSON.stringify(r))
        );
      }
    }

    const archiveReason = merged.resetAt > snapshot.state.resetAt
      ? 'reset_all'
      : removedServerRecords.length > 1
        ? 'reset_range'
        : 'delete';
    for (const removedRec of removedServerRecords) {
      const existingId = String(removedRec.id);
      statements.push(
        env.DB.prepare(
          `INSERT INTO records_archive (record_id, archived_at, reason, payload_json)
           VALUES (?, ?, ?, ?)`
        ).bind(existingId, nowIso, archiveReason, JSON.stringify(removedRec))
      );
      statements.push(
        env.DB.prepare('DELETE FROM inspection_records WHERE id = ?').bind(existingId)
      );
    }

    // 2. Diff deleted_records
    const newDeletedIds = [];
    for (const id of merged.deletedIds) {
      if (!snapshot.existingDeletedSet.has(id)) {
        newDeletedIds.push(id);
      }
    }
    newDeletedIds.forEach((id, idx) => {
      statements.push(
        env.DB.prepare(
          'INSERT OR IGNORE INTO deleted_records (id, deleted_at) VALUES (?, ?)'
        ).bind(id, nowMs + idx)
      );
    });
    const mergedDeletedSet = new Set(merged.deletedIds);
    for (const row of snapshot.deletedRows) {
      const rowId = String(row.id);
      if (!mergedDeletedSet.has(rowId)) {
        statements.push(
          env.DB.prepare('DELETE FROM deleted_records WHERE id = ?').bind(rowId)
        );
      }
    }

    // 3. Diff sig_registry
    for (const key of Object.keys(merged.sigRegistry).sort()) {
      const val = merged.sigRegistry[key];
      const nextSig = stableStringify(val);
      if (snapshot.existingSigs.get(key) !== nextSig) {
        statements.push(
          env.DB.prepare(
            `INSERT INTO sig_registry (reg_key, updated_at, payload_json)
             VALUES (?, ?, ?)
             ON CONFLICT(reg_key) DO UPDATE SET
               updated_at = excluded.updated_at,
               payload_json = excluded.payload_json`
          ).bind(key, Number(val.updatedAt) || 0, JSON.stringify(val))
        );
      }
    }

    // 4. Diff personnel_registry
    for (const key of Object.keys(merged.personnelRegistry).sort()) {
      const val = merged.personnelRegistry[key];
      const nextSig = stableStringify(val);
      if (snapshot.existingPers.get(key) !== nextSig) {
        statements.push(
          env.DB.prepare(
            `INSERT INTO personnel_registry (reg_key, updated_at, payload_json)
             VALUES (?, ?, ?)
             ON CONFLICT(reg_key) DO UPDATE SET
               updated_at = excluded.updated_at,
               payload_json = excluded.payload_json`
          ).bind(key, Number(val.updatedAt) || 0, JSON.stringify(val))
        );
      }
    }

    // 5. Diff app_meta keys
    const metaCandidates = [
      ['doc', merged.doc],
      ['docHist', merged.docHist],
      ['resetAt', merged.resetAt],
      ['qaPin', merged.qaPin],
    ];
    for (const [metaKey, nextVal] of metaCandidates) {
      if (nextVal === null && !snapshot.metaMap.has(metaKey)) continue;
      const existingRow = snapshot.metaMap.get(metaKey);
      const existingSig = existingRow ? stableStringify(safeJsonParse(existingRow.value_json, null)) : '';
      const nextSig = stableStringify(nextVal);
      if (!existingRow || existingSig !== nextSig) {
        statements.push(
          env.DB.prepare(
            `INSERT INTO app_meta (meta_key, value_json, updated_at)
             VALUES (?, ?, ?)
             ON CONFLICT(meta_key) DO UPDATE SET
               value_json = excluded.value_json,
               updated_at = excluded.updated_at`
          ).bind(metaKey, JSON.stringify(nextVal), nowIso)
        );
      }
    }

    const allStatements = [...photoStatements, ...statements];
    const didWrite = allStatements.length > 0;
    if (!isQaAuthorized && attemptedPrivileged && !didWrite) {
      console.warn(JSON.stringify({
        event: 'qa_auth_rejected',
        path: url.pathname,
        resetAtIncreased,
        qaPinChanged,
        deletedLockedRecord,
        bulkDelete,
        unlockedLockedRecord,
      }));
      return jsonResponse({ ok: false, error: 'Admin / QA PIN verification required on server' }, 403);
    }
    let nextRev = snapshot.syncVersion.rev;
    let nextUpdatedAt = snapshot.syncVersion.updatedAt;

    if (didWrite) {
      nextRev = snapshot.syncVersion.rev + 1;
      nextUpdatedAt = nowIso;
      allStatements.push(
        env.DB.prepare(
          `INSERT INTO app_meta (meta_key, value_json, updated_at)
           VALUES ('syncVersion', ?, ?)
           ON CONFLICT(meta_key) DO UPDATE SET
             value_json = excluded.value_json,
             updated_at = excluded.updated_at`
        ).bind(JSON.stringify({ rev: nextRev, updatedAt: nextUpdatedAt }), nextUpdatedAt)
      );
      await runBatchChunks(env.DB, allStatements);
    }

    const responseData = {
      records: merged.records,
      doc: merged.doc,
      docHist: merged.docHist,
      deletedIds: merged.deletedIds,
      resetAt: merged.resetAt,
      qaPin: merged.qaPin,
      sigRegistry: merged.sigRegistry,
      personnelRegistry: merged.personnelRegistry,
      lastUpdated: nextUpdatedAt,
    };

    return jsonResponse({
      ok: true,
      rev: nextRev,
      updatedAt: nextUpdatedAt,
      appVersion: APP_VERSION,
      changed: didWrite,
      data: responseData,
    });
  }

  return jsonResponse({ ok: false, error: 'Not found' }, 404);
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname.startsWith('/api/')) {
      try {
        return await handleApiRequest(request, env, url);
      } catch (err) {
        console.error(JSON.stringify({
          event: 'api_error',
          path: url.pathname,
          method: request.method,
          message: err && err.message ? String(err.message) : String(err),
        }));
        return jsonResponse({ ok: false, error: 'Internal server error' }, 500);
      }
    }
    return env.ASSETS.fetch(request);
  },
};
