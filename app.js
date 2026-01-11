import { initializeApp } from "https://www.gstatic.com/firebasejs/10.12.5/firebase-app.js";
import {
  getDatabase,
  ref,
  onValue,
  set,
  serverTimestamp,
} from "https://www.gstatic.com/firebasejs/10.12.5/firebase-database.js";

(() => {
  /**
   * LIVE-SYNC (Firebase Realtime Database)
   * - Hvis window.__FIREBASE_CONFIG__ er fylt inn → live sync aktivert
   * - Ellers kjører appen lokalt (localStorage) som før
   *
   * Synk-modell:
   * - Ett felles "roomKey" (lagkode) bestemmer hvilken gruppe som deler data
   * - Data ligger på: /rooms/<roomKey>/state
   * - Last-write-wins med updatedAtMs + clientId
   */

  const STORAGE_KEY = "nidaros_hockey_lineup_classic_v8";
  const ROOM_KEY_STORAGE = "nidaros_hockey_room_key_v1";
  const CLIENT_ID_KEY = "nidaros_hockey_client_id_v1";

  const LINE_POS = ["LW", "C", "RW", "LD", "RD"];

  const LINE_DEFS = [
    { id: "R1", title: "1. rekke" },
    { id: "R2", title: "2. rekke" },
    { id: "R3", title: "3. rekke" },
    { id: "R4", title: "4. rekke" },
  ];

  const LIST_DEFS = [
    { id: "GK1", title: "Målvakt 1", limit: 1 },
    { id: "GK2", title: "Målvakt 2", limit: 1 },
    { id: "PP1", title: "Powerplay 1", limit: 5 },
    { id: "PP2", title: "Powerplay 2", limit: 5 },
    { id: "BP1", title: "Boxplay 1", limit: 4 },
    { id: "BP2", title: "Boxplay 2", limit: 4 },
  ];

  function makeEmptyLine() {
    const obj = {};
    for (const p of LINE_POS) obj[p] = null;
    return obj;
  }

  const DEFAULT_STATE = {
    meta: {
      updatedAtMs: 0,
      updatedBy: "",
    },
    players: [
      { "id": "p25", "name": "Alexander Johansson", "availability": "FRISK", "number": 25 },
      { "id": "p1", "name": "Håkon Juklestad Eskeland", "availability": "FRISK", "number": 1 },
      { "id": "p78", "name": "Joakim Stokvik", "availability": "FRISK", "number": 78 },
      { "id": "p11", "name": "Adam Bäckehag", "availability": "SKADE", "number": 11, "etaDays": 7 },
      { "id": "p5", "name": "Noah Sandø Gagnås", "availability": "FRISK", "number": 5 },
      { "id": "p19", "name": "Anders Jonassen", "availability": "FRISK", "number": 19 },
      { "id": "p44", "name": "Albert Lyckåsen", "availability": "FRISK", "number": 44 },
      { "id": "p0a", "name": "Chris Wikdahl Lysholm", "availability": "FRISK" },
      { "id": "p8", "name": "Hugo Niemi", "availability": "FRISK", "number": 8 },
      { "id": "p7", "name": "Robin Sakshaug", "availability": "FRISK", "number": 7 },
      { "id": "p55", "name": "Johan Tørres Selnes", "availability": "FRISK", "number": 55 },
      { "id": "p0b", "name": "Bård Valstad Solheim", "availability": "FRISK" },
      { "id": "p54", "name": "Matteus Söderbom", "availability": "FRISK", "number": 54 },
      { "id": "p79", "name": "Sander Vedul-Kjelsås", "availability": "SKADE", "number": 79, "etaDays": 7 },
      { "id": "p3", "name": "Anton Öhman", "availability": "FRISK", "number": 3 },
      { "id": "p68", "name": "Max Henrik Hagesveen Andresen", "availability": "FRISK", "number": 68 },
      { "id": "p62", "name": "Zebastian Bodini Schmitt", "availability": "FRISK", "number": 62 },
      { "id": "p0c", "name": "Emil Dahl", "availability": "FRISK" },
      { "id": "p52", "name": "Svein Petter Falk-Larssen", "availability": "FRISK", "number": 52 },
      { "id": "p95", "name": "Lukas Fransson", "availability": "FRISK", "number": 95 },
      { "id": "p15", "name": "David Hallström", "availability": "FRISK", "number": 15 },
      { "id": "p71", "name": "Simen Solbakken Haugen", "availability": "FRISK", "number": 71 },
      { "id": "p36", "name": "Ole Indergaard", "availability": "FRISK", "number": 36 },
      { "id": "p66", "name": "Sondre Krogh", "availability": "FRISK", "number": 66 },
      { "id": "p89", "name": "Ole Christian Westad Larssen", "availability": "FRISK", "number": 89 },
      { "id": "p93", "name": "Daniel Sakshaug", "availability": "FRISK", "number": 93 },
      { "id": "p14", "name": "Teemu Siironen", "availability": "FRISK", "number": 14 },
      { "id": "p9", "name": "Truls Strand", "availability": "FRISK", "number": 9 },
      { "id": "p64", "name": "Lukas Tjore", "availability": "FRISK", "number": 64 },
      { "id": "p23", "name": "Ludwig Wistén", "availability": "FRISK", "number": 23 }
    ],
    lines: LINE_DEFS.reduce((acc, l) => ((acc[l.id] = makeEmptyLine()), acc), {}),
    slots: LIST_DEFS.reduce((acc, s) => ((acc[s.id] = []), acc), {}),
  };

  /** @type {any} */
  let state = null;

  // Firebase runtime
  let firebaseEnabled = false;
  let db = null;
  let roomKey = null;
  let stateRef = null;
  let isApplyingRemote = false;
  let lastRemoteUpdatedAtMs = 0;

  const syncEl = document.getElementById("syncStatus");

  function setSyncStatus(text, cls) {
    if (!syncEl) return;
    syncEl.textContent = text;
    syncEl.classList.remove("sync--ok", "sync--live", "sync--err");
    if (cls) syncEl.classList.add(cls);
  }

  function uid() {
    return Math.random().toString(16).slice(2) + Date.now().toString(16);
  }

  function getClientId() {
    let id = localStorage.getItem(CLIENT_ID_KEY);
    if (!id) {
      id = uid();
      localStorage.setItem(CLIENT_ID_KEY, id);
    }
    return id;
  }
  const clientId = getClientId();

  function clamp(n, min, max) {
    return Math.max(min, Math.min(max, n));
  }

  function structuredCloneSafe(x) {
    try {
      return structuredClone(x);
    } catch {
      return JSON.parse(JSON.stringify(x));
    }
  }

  function normalizeLoaded(parsed) {
    if (!parsed || !Array.isArray(parsed.players)) return structuredCloneSafe(DEFAULT_STATE);

    if (!parsed.meta) parsed.meta = { updatedAtMs: 0, updatedBy: "" };
    if (typeof parsed.meta.updatedAtMs !== "number") parsed.meta.updatedAtMs = 0;
    if (typeof parsed.meta.updatedBy !== "string") parsed.meta.updatedBy = "";

    if (!parsed.lines) parsed.lines = {};
    for (const l of LINE_DEFS) {
      if (!parsed.lines[l.id]) parsed.lines[l.id] = makeEmptyLine();
      for (const pos of LINE_POS) {
        if (!(pos in parsed.lines[l.id])) parsed.lines[l.id][pos] = null;
      }
    }

    if (!parsed.slots) parsed.slots = {};
    for (const s of LIST_DEFS) {
      if (!Array.isArray(parsed.slots[s.id])) parsed.slots[s.id] = [];
    }

    return parsed;
  }

  function loadLocal() {
    try {
      const raw = localStorage.getItem(STORAGE_KEY);
      if (!raw) return structuredCloneSafe(DEFAULT_STATE);
      return normalizeLoaded(JSON.parse(raw));
    } catch {
      return structuredCloneSafe(DEFAULT_STATE);
    }
  }

  function saveLocal() {
    localStorage.setItem(STORAGE_KEY, JSON.stringify(state));
  }

  function markDirtyAndSave() {
    state.meta.updatedAtMs = Date.now();
    state.meta.updatedBy = clientId;

    // Always keep local copy for fast startup / offline
    saveLocal();

    // If Firebase enabled, push to room
    if (firebaseEnabled && stateRef && !isApplyingRemote) {
      // debounce writes slightly to avoid spam when typing
      scheduleRemoteWrite();
    }
  }

  let remoteWriteTimer = null;
  function scheduleRemoteWrite() {
    if (remoteWriteTimer) clearTimeout(remoteWriteTimer);
    remoteWriteTimer = setTimeout(() => {
      remoteWriteTimer = null;
      pushRemote();
    }, 250);
  }

  async function pushRemote() {
    if (!firebaseEnabled || !stateRef) return;
    try {
      setSyncStatus("Synker…", "sync--live");
      await set(stateRef, {
        state,
        meta: {
          updatedAtMs: state.meta.updatedAtMs,
          updatedBy: state.meta.updatedBy,
          serverTime: serverTimestamp(),
        },
      });
      setSyncStatus("Live", "sync--ok");
    } catch (e) {
      console.error(e);
      setSyncStatus("Feil", "sync--err");
    }
  }

  function initFirebaseIfConfigured() {
    const cfg = window.__FIREBASE_CONFIG__;
    const hasCfg = cfg && cfg.apiKey && cfg.projectId && (cfg.databaseURL || cfg.databaseURL === "");
    if (!hasCfg) {
      setSyncStatus("Offline", null);
      return;
    }

    // room key: from URL hash (? not), else localStorage, else ask once
    roomKey = new URLSearchParams(location.hash.replace(/^#/, "")).get("room") || localStorage.getItem(ROOM_KEY_STORAGE);
    if (!roomKey) {
      roomKey = prompt("Lagkode for live-synk? (f.eks. NIDAROS-A)") || "default";
      roomKey = roomKey.trim() || "default";
      localStorage.setItem(ROOM_KEY_STORAGE, roomKey);
      // also put in hash for easy sharing
      location.hash = "room=" + encodeURIComponent(roomKey);
    }

    try {
      const app = initializeApp(cfg);
      db = getDatabase(app);
      stateRef = ref(db, `rooms/${roomKey}/state`);
      firebaseEnabled = true;
      setSyncStatus("Kobler…", "sync--live");

      onValue(
        stateRef,
        (snap) => {
          const val = snap.val();
          if (!val || !val.state) {
            // First writer wins: push our local/default state to create room
            setSyncStatus("Oppretter…", "sync--live");
            pushRemote();
            return;
          }

          const incoming = normalizeLoaded(val.state);
          const incomingUpdatedAt = (incoming.meta && typeof incoming.meta.updatedAtMs === "number") ? incoming.meta.updatedAtMs : 0;

          // apply if remote newer than what we have seen and newer than our local
          if (incomingUpdatedAt > lastRemoteUpdatedAtMs && incomingUpdatedAt > (state?.meta?.updatedAtMs || 0)) {
            isApplyingRemote = true;
            state = incoming;
            lastRemoteUpdatedAtMs = incomingUpdatedAt;
            saveLocal(); // keep local in sync
            render();
            isApplyingRemote = false;
          } else {
            // keep status "Live" anyway when connected
            setSyncStatus("Live", "sync--ok");
          }
        },
        (err) => {
          console.error(err);
          setSyncStatus("Feil", "sync--err");
        }
      );
    } catch (e) {
      console.error(e);
      setSyncStatus("Feil", "sync--err");
      firebaseEnabled = false;
    }
  }

  function playersMapById() {
    const map = {};
    for (const p of state.players) map[p.id] = p;
    return map;
  }

  function statusLabel(a) {
    if (a === "FRISK") return "Frisk";
    if (a === "SKADE") return "Skade";
    return "Syk";
  }

  function pillClass(a) {
    if (a === "FRISK") return "pill pill--frisk";
    if (a === "SKADE") return "pill pill--skade";
    return "pill pill--syk";
  }

  function pillText(p) {
    if (p.availability === "FRISK") return statusLabel(p.availability);
    if (typeof p.etaDays === "number") return `${statusLabel(p.availability)} (~${p.etaDays}d)`;
    return statusLabel(p.availability);
  }

  // DOM refs
  const rosterList = document.getElementById("rosterList");
  const linesGrid = document.getElementById("linesGrid");
  const goaliesGrid = document.getElementById("goaliesGrid");
  const specialGrid = document.getElementById("specialGrid");

  const tplRosterRow = document.getElementById("tplRosterRow");
  const tplLineCard = document.getElementById("tplLineCard");
  const tplListSlot = document.getElementById("tplListSlot");
  const tplPlacement = document.getElementById("tplPlacement");

  const btnAdd = document.getElementById("btnAdd");
  const btnResetRoster = document.getElementById("btnResetRoster");
  const btnClearAll = document.getElementById("btnClearAll");
  const btnPrint = document.getElementById("btnPrint");

  // DnD helpers
  function setDragData(e, payload) {
    e.dataTransfer.setData("application/json", JSON.stringify(payload));
    e.dataTransfer.effectAllowed = "move";
  }
  function getDragData(e) {
    try {
      const raw = e.dataTransfer.getData("application/json");
      if (!raw) return null;
      return JSON.parse(raw);
    } catch {
      return null;
    }
  }

  function createPlacementNode(playerId, context) {
    const p = playersMapById()[playerId];
    if (!p) return null;
    const node = tplPlacement.content.firstElementChild.cloneNode(true);

    const num = p.number !== undefined && p.number !== null && p.number !== "" ? `#${p.number} ` : "";
    node.querySelector(".placement__name").textContent = `${num}${p.name || "(uten navn)"}`;

    const pillEl = node.querySelector(".placement__pill");
    pillEl.className = pillClass(p.availability);
    pillEl.textContent = pillText(p);

    const btnRemove = node.querySelector(".placement__remove");
    btnRemove.addEventListener("click", () => {
      if (context.kind === "line") {
        state.lines[context.lineId][context.pos] = null;
      } else {
        state.slots[context.slotId].splice(context.index, 1);
      }
      markDirtyAndSave();
      render();
    });

    node.addEventListener("dragstart", (e) => {
      node.classList.add("dragging");
      setDragData(e, { kind: "placement", playerId, ...context });
    });
    node.addEventListener("dragend", () => node.classList.remove("dragging"));

    return node;
  }

  function setPrintDates() {
    const els = document.querySelectorAll(".print-head__date");
    const now = new Date();
    const txt = now.toLocaleDateString("no-NO", { year: "numeric", month: "2-digit", day: "2-digit" });
    els.forEach((el) => {
      el.textContent = txt;
    });
  }

  function renderRoster() {
    rosterList.innerHTML = "";
    for (const p of state.players) {
      const node = tplRosterRow.content.firstElementChild.cloneNode(true);
      node.dataset.playerId = p.id;

      const inpNumber = node.querySelector(".roster-row__number");
      const inpName = node.querySelector(".roster-row__name");
      const selStatus = node.querySelector(".roster-row__status");
      const etaWrap = node.querySelector(".eta");
      const etaInput = node.querySelector(".eta__input");
      const btnDec = node.querySelector(".eta__btn--dec");
      const btnInc = node.querySelector(".eta__btn--inc");
      const chips = node.querySelectorAll(".chip");
      const pill = node.querySelector(".pill");
      const btnDelete = node.querySelector(".roster-row__delete");
      const handle = node.querySelector(".drag-handle");

      inpName.value = p.name ?? "";
      inpNumber.value = p.number !== undefined && p.number !== null ? String(p.number) : "";
      inpName.addEventListener("focus", () => inpName.select());
      inpNumber.addEventListener("focus", () => inpNumber.select());

      selStatus.value = p.availability ?? "FRISK";
      pill.className = pillClass(p.availability);
      pill.textContent = pillText(p);

      const showEta = p.availability !== "FRISK";
      etaWrap.style.display = showEta ? "flex" : "none";
      etaInput.value = typeof p.etaDays === "number" ? String(p.etaDays) : "";

      function setEtaDays(next) {
        if (p.availability === "FRISK") return;
        const n = clamp(Number(next), 0, 365);
        if (!Number.isFinite(n)) return;
        p.etaDays = n;
        markDirtyAndSave();
        render();
      }

      btnDec.addEventListener("click", () => {
        const cur = typeof p.etaDays === "number" ? p.etaDays : 0;
        setEtaDays(cur - 1);
      });
      btnInc.addEventListener("click", () => {
        const cur = typeof p.etaDays === "number" ? p.etaDays : 0;
        setEtaDays(cur + 1);
      });

      chips.forEach((c) => {
        c.addEventListener("click", () => {
          const add = c.getAttribute("data-add");
          const setv = c.getAttribute("data-set");
          if (setv !== null) {
            setEtaDays(Number(setv));
            return;
          }
          if (add !== null) {
            const cur = typeof p.etaDays === "number" ? p.etaDays : 0;
            setEtaDays(cur + Number(add));
          }
        });
      });

      etaInput.addEventListener(
        "wheel",
        (e) => {
          e.preventDefault();
          const delta = e.deltaY > 0 ? -1 : 1;
          const cur = typeof p.etaDays === "number" ? p.etaDays : 0;
          setEtaDays(cur + delta);
        },
        { passive: false }
      );

      inpNumber.addEventListener("input", () => {
        const v = inpNumber.value;
        if (v === "") {
          delete p.number;
        } else {
          const n = clamp(Number(v), 0, 99);
          if (Number.isFinite(n)) p.number = n;
        }
        markDirtyAndSave();
        render();
      });

      inpName.addEventListener("input", () => {
        p.name = inpName.value;
        markDirtyAndSave();
        render();
      });

      selStatus.addEventListener("change", () => {
        p.availability = selStatus.value;
        if (p.availability === "FRISK") delete p.etaDays;
        else if (typeof p.etaDays !== "number") p.etaDays = 7;
        markDirtyAndSave();
        render();
      });

      etaInput.addEventListener("input", () => {
        const v = etaInput.value;
        if (v === "") delete p.etaDays;
        else {
          const n = clamp(Number(v), 0, 365);
          if (Number.isFinite(n)) p.etaDays = n;
        }
        markDirtyAndSave();
        render();
      });

      btnDelete.addEventListener("click", () => {
        if (!confirm("Slette spiller (fjernes også fra alle oppsett)?")) return;
        state.players = state.players.filter((x) => x.id !== p.id);

        for (const l of LINE_DEFS) {
          for (const pos of LINE_POS) {
            if (state.lines[l.id][pos] === p.id) state.lines[l.id][pos] = null;
          }
        }

        for (const s of LIST_DEFS) {
          state.slots[s.id] = state.slots[s.id].filter((pid) => pid !== p.id);
        }

        markDirtyAndSave();
        render();
      });

      handle.addEventListener("dragstart", (e) => {
        node.classList.add("dragging");
        setDragData(e, { kind: "player", playerId: p.id });
      });
      handle.addEventListener("dragend", () => node.classList.remove("dragging"));

      rosterList.appendChild(node);
    }
  }

  function renderLines() {
    const pmap = playersMapById();
    linesGrid.innerHTML = "";

    for (const lineDef of LINE_DEFS) {
      const card = tplLineCard.content.firstElementChild.cloneNode(true);
      card.dataset.line = lineDef.id;
      card.querySelector(".line__title").textContent = lineDef.title;

      const grid = card.querySelector(".line__grid");
      const posCells = grid.querySelectorAll(".pos");

      posCells.forEach((posEl) => {
        const pos = posEl.dataset.pos;
        const drop = posEl.querySelector(".pos__drop");
        drop.innerHTML = "";

        const currentPlayerId = state.lines[lineDef.id][pos];
        if (currentPlayerId && pmap[currentPlayerId]) {
          const placementNode = createPlacementNode(currentPlayerId, { kind: "line", lineId: lineDef.id, pos });
          if (placementNode) drop.appendChild(placementNode);
        } else {
          const hint = document.createElement("div");
          hint.className = "slot__empty";
          hint.textContent = "Dra hit…";
          drop.appendChild(hint);
        }

        drop.addEventListener("dragover", (e) => {
          e.preventDefault();
          posEl.classList.add("over");
          e.dataTransfer.dropEffect = "move";
        });
        drop.addEventListener("dragleave", () => posEl.classList.remove("over"));
        drop.addEventListener("drop", (e) => {
          e.preventDefault();
          posEl.classList.remove("over");
          const payload = getDragData(e);
          if (!payload) return;
          handleDropToLinePos(lineDef.id, pos, payload);
        });
      });

      linesGrid.appendChild(card);
    }
  }

  function renderListSlots(containerEl, listDefs) {
    const pmap = playersMapById();
    containerEl.innerHTML = "";

    for (const slotDef of listDefs) {
      const slotNode = tplListSlot.content.firstElementChild.cloneNode(true);
      slotNode.dataset.slot = slotDef.id;

      const title = slotNode.querySelector(".slot__title");
      const count = slotNode.querySelector(".slot__count");
      const drop = slotNode.querySelector(".slot__drop");
      const empty = slotNode.querySelector(".slot__empty");
      const list = slotNode.querySelector(".slot__list");
      const full = slotNode.querySelector(".slot__full");

      title.textContent = slotDef.title;

      const arr = state.slots[slotDef.id] || [];
      count.textContent = `${arr.length}/${slotDef.limit}`;
      empty.style.display = arr.length === 0 ? "block" : "none";
      full.style.display = arr.length >= slotDef.limit ? "block" : "none";

      list.innerHTML = "";
      arr.forEach((playerId, index) => {
        if (!pmap[playerId]) return;
        const place = createPlacementNode(playerId, { kind: "slot", slotId: slotDef.id, index });
        if (!place) return;

        place.addEventListener("dragover", (e) => {
          e.preventDefault();
          e.dataTransfer.dropEffect = "move";
        });
        place.addEventListener("drop", (e) => {
          e.preventDefault();
          const payload = getDragData(e);
          if (!payload) return;
          handleDropToListSlot(slotDef.id, payload, index);
        });

        list.appendChild(place);
      });

      drop.addEventListener("dragover", (e) => {
        e.preventDefault();
        drop.classList.add("over");
        e.dataTransfer.dropEffect = "move";
      });
      drop.addEventListener("dragleave", () => drop.classList.remove("over"));
      drop.addEventListener("drop", (e) => {
        e.preventDefault();
        drop.classList.remove("over");
        const payload = getDragData(e);
        if (!payload) return;
        handleDropToListSlot(slotDef.id, payload, null);
      });

      containerEl.appendChild(slotNode);
    }
  }

  function handleDropToLinePos(lineId, pos, payload) {
    const incomingId = payload.playerId;
    if (!incomingId) return;

    if (payload.kind === "placement") {
      if (payload.lineId && payload.pos) {
        state.lines[payload.lineId][payload.pos] = null;
      } else if (payload.slotId && typeof payload.index === "number") {
        state.slots[payload.slotId].splice(payload.index, 1);
      }
    }

    state.lines[lineId][pos] = incomingId;
    markDirtyAndSave();
    render();
  }

  function handleDropToListSlot(targetSlotId, payload, insertIndex) {
    const slotDef = LIST_DEFS.find((s) => s.id === targetSlotId);
    if (!slotDef) return;

    const targetArr = state.slots[targetSlotId];
    if (!Array.isArray(targetArr)) state.slots[targetSlotId] = [];

    const incomingId = payload.playerId;
    if (!incomingId) return;

    if (payload.kind === "placement" && payload.lineId && payload.pos) {
      state.lines[payload.lineId][payload.pos] = null;
    }

    if (payload.kind === "placement" && payload.slotId && typeof payload.index === "number") {
      const fromSlot = payload.slotId;
      const fromIndex = payload.index;

      if (fromSlot === targetSlotId) {
        const [moved] = state.slots[fromSlot].splice(fromIndex, 1);
        const idx = insertIndex === null || insertIndex === undefined ? state.slots[fromSlot].length : insertIndex;
        state.slots[fromSlot].splice(idx, 0, moved);
        markDirtyAndSave();
        render();
        return;
      }

      const [moved] = state.slots[fromSlot].splice(fromIndex, 1);

      if (state.slots[targetSlotId].length >= slotDef.limit) {
        state.slots[fromSlot].splice(fromIndex, 0, moved);
        markDirtyAndSave();
        render();
        return;
      }

      if (insertIndex === null || insertIndex === undefined) state.slots[targetSlotId].push(moved);
      else state.slots[targetSlotId].splice(insertIndex, 0, moved);

      markDirtyAndSave();
      render();
      return;
    }

    if (payload.kind === "player") {
      if (targetArr.length >= slotDef.limit) return;
      if (insertIndex === null || insertIndex === undefined) targetArr.push(incomingId);
      else targetArr.splice(insertIndex, 0, incomingId);
      markDirtyAndSave();
      render();
      return;
    }

    if (payload.kind === "placement" && payload.lineId && payload.pos) {
      if (targetArr.length >= slotDef.limit) return;
      if (insertIndex === null || insertIndex === undefined) targetArr.push(incomingId);
      else targetArr.splice(insertIndex, 0, incomingId);
      markDirtyAndSave();
      render();
    }
  }

  function addPlayer() {
    const numberRaw = prompt("Draktnummer? (valgfritt)");
    let number = null;
    if (numberRaw !== null) {
      const t = String(numberRaw).trim();
      if (t !== "") {
        const n = clamp(Number(t), 0, 99);
        if (Number.isFinite(n)) number = n;
      }
    }
    const name = prompt("Navn på spiller?");
    if (!name) return;
    const trimmed = name.trim();
    if (!trimmed) return;

    const obj = { id: uid(), name: trimmed, availability: "FRISK" };
    if (number !== null) obj.number = number;
    state.players.unshift(obj);
    markDirtyAndSave();
    render();
  }

  function resetRoster() {
    if (!confirm("Tilbakestille spillerstall og fjerne alle lagrede endringer på denne enheten?")) return;
    localStorage.removeItem(STORAGE_KEY);
    // keep room key + client id
    location.reload();
  }

  function clearAll() {
    if (!confirm("Tømme alt (rekker/PP/BP/keepere)?")) return;
    for (const l of LINE_DEFS) state.lines[l.id] = makeEmptyLine();
    for (const s of LIST_DEFS) state.slots[s.id] = [];
    markDirtyAndSave();
    render();
  }

  function printPdf() {
    window.print();
  }

  function render() {
    setPrintDates();
    renderRoster();
    renderLines();
    renderListSlots(goaliesGrid, LIST_DEFS.filter((s) => s.id === "GK1" || s.id === "GK2"));
    renderListSlots(specialGrid, LIST_DEFS.filter((s) => s.id !== "GK1" && s.id !== "GK2"));
  }

  btnAdd.addEventListener("click", addPlayer);
  if (btnResetRoster) btnResetRoster.addEventListener("click", resetRoster);
  btnClearAll.addEventListener("click", clearAll);
  btnPrint.addEventListener("click", printPdf);

  // Startup: load local state, then optionally live sync (which can override if remote newer)
  state = loadLocal();
  render();
  initFirebaseIfConfigured();
})();
