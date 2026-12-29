// The cluster as the page knows it, shared by the 3D stage (scene3d.js) and the
// flat fallback (scene.js): differences between two `state` results become
// elections, crashes and truncations, and delivered events become messages in
// flight. A renderer overrides the effect methods and draws what is here.
//
// Two things are drawn by inference and say so here: a delivered response event
// names its client but not the node that sent it, so it is drawn from the node
// that client last sent a request to; and when the dropped-message counter rises,
// sparks are drawn on a cut link (or, with no cut, on a random link), since a lost
// message is never delivered and so never appears as an event.

export const TAU = Math.PI * 2;
export const lerp = (a, b, t) => a + (b - a) * t;
export const clamp = (x, lo, hi) => Math.max(lo, Math.min(hi, x));
export const ease = (t) => 1 - Math.pow(1 - clamp(t, 0, 1), 3);
export const back = (t) => { t = clamp(t, 0, 1); const c = 1.9; return 1 + (c + 1) * Math.pow(t - 1, 3) + c * Math.pow(t - 1, 2); };

export const ROLE_LABEL = { leader: "leader", follower: "follower", candidate: "candidate", "pre-candidate": "pre-candidate" };
const GROUP_RE = /(metadata|sim-data-\d+|__consumer_offsets-\d+)/;

// One colour per leader epoch, for the rings of the 3D towers and the log strips.
// The first epoch is the page's neutral, so a healthy cluster is monochrome and
// colour appears only once there has been an election. The values come from the
// theme (--e1 … --e6 in style.css).
let EPOCHS = ["#2b2b2f", "#f4611e", "#00a583", "#e0a000", "#d6427a", "#5f8f00"];
export const epochColor = (e) => (e < 1 ? "#8a8a86" : e === 1 ? EPOCHS[0] : EPOCHS[1 + ((e - 2) % (EPOCHS.length - 1))]);

export function niceUnit(x) {
  const p = Math.pow(10, Math.floor(Math.log10(Math.max(1, x))));
  for (const m of [1, 2, 5, 10]) if (m * p >= x) return m * p;
  return 10 * p;
}

// colour helpers: the palette comes from CSS custom properties as hex or rgb()
const parsed = new Map();
export function rgb(c) {
  if (parsed.has(c)) return parsed.get(c);
  let r = 128, g = 128, b = 128;
  const s = c.trim();
  if (s[0] === "#") {
    const h = s.length === 4 ? s.slice(1).split("").map((x) => x + x).join("") : s.slice(1, 7);
    r = parseInt(h.slice(0, 2), 16); g = parseInt(h.slice(2, 4), 16); b = parseInt(h.slice(4, 6), 16);
  } else {
    const m = s.match(/[\d.]+/g);
    if (m) [r, g, b] = m.map(Number);
  }
  const v = [r, g, b];
  parsed.set(c, v);
  return v;
}
export function withA(c, a) { const [r, g, b] = rgb(c); return `rgba(${r},${g},${b},${clamp(a, 0, 1).toFixed(3)})`; }
export function mix(c1, c2, t) {
  const a = rgb(c1), b = rgb(c2);
  return `rgb(${Math.round(lerp(a[0], b[0], t))},${Math.round(lerp(a[1], b[1], t))},${Math.round(lerp(a[2], b[2], t))})`;
}

const COLOR_NAMES = ["paper", "paper-2", "paper-3", "card", "stage", "sky-top", "sky-bottom", "floor", "ink", "ink-2", "ink-dim", "line", "line-2",
  "heart", "sap", "sap-hi", "sapwood", "leaf", "leaf-2", "ember", "frost", "mud", "bark", "ash", "flight",
  "signal", "ok", "fault", "msg", "msg-2", "client", "e1", "e2", "e3", "e4", "e5", "e6"];

export class ClusterModel {
  constructor(hits, cb) {
    this.hits = hits;
    this.cb = cb; // {menu(id, byKey), plug(id), isolate(id), shake(), background()}
    this.nodes = new Map();
    this.clients = new Map();
    this.clientKinds_ = {};
    this.lastReq = {};
    this.parts = [];
    this.fx = [];
    this.focus = "sim-data-0";
    this.cut = new Set();
    this.dropped = 0;
    this.drag = null;
    this.peeking = false;
    this.n = 0;
    const mq = matchMedia("(prefers-reduced-motion: reduce)");
    this.reduced = mq.matches;
    mq.addEventListener?.("change", (e) => { this.reduced = e.matches; });
  }

  readColors() {
    const cs = getComputedStyle(document.documentElement);
    this.col = {};
    for (const k of COLOR_NAMES) this.col[k] = cs.getPropertyValue("--" + k).trim() || "#888";
    this.dark = (cs.getPropertyValue("color-scheme") || "").includes("dark");
    this.fontMono = cs.getPropertyValue("--mono").trim() || "monospace";
    this.fontDisplay = cs.getPropertyValue("--body").trim() || "sans-serif";
    EPOCHS = [1, 2, 3, 4, 5, 6].map((i) => this.col["e" + i]);
  }

  setCluster(n) {
    for (const nd of this.nodes.values()) nd.hit.remove();
    this.nodes.clear();
    this.clients.clear();
    this.clientKinds_ = {};
    this.lastReq = {};
    this.parts = [];
    this.fx = [];
    this.cut = new Set();
    this.dropped = 0;
    for (let id = 1; id <= n; id++) {
      const hit = document.createElement("button");
      hit.className = "hit";
      hit.type = "button";
      hit.dataset.node = id;
      hit.addEventListener("click", (e) => { if (e.detail === 0) this.cb.menu(id, true); });
      this.hits.appendChild(hit);
      const nd = { id, hit, st: null, g: null, groups: [], up: true, core: 0, sap: 0, crack: 0, gray: 0, crown: 0,
        crownT: -1e9, pulseT: -1e9, beatT: -1e9, truncT: -1e9, restartT: -1e9, off: [0, 0], iso: 0, isoTarget: 0, dragOff: null };
      this.newNode(nd);
      this.nodes.set(id, nd);
    }
    this.n = n;
    this.layout();
  }

  // ---------------------------------------------------------------- clients
  set clientKinds(k) {
    const changed = JSON.stringify(k) !== JSON.stringify(this.clientKinds_);
    this.clientKinds_ = k;
    if (changed) this.layoutClients();
  }
  get clientKinds() { return this.clientKinds_; }

  client(id) {
    let c = this.clients.get(id);
    if (!c) {
      c = { id, x: undefined, y: undefined, flash: -1e9 };
      this.clients.set(id, c);
      this.layoutClients();
    }
    return c;
  }
  // writers (admin, producers, committers) on one side, readers on the other
  sides() {
    const ids = [...this.clients.keys()].sort((a, b) => a - b);
    const left = [], right = [];
    if (ids.some((id) => this.clientKinds_[id])) {
      for (const id of ids) (/fetch|hunt|read/.test(this.clientKinds_[id] || "") ? right : left).push(id);
    } else ids.forEach((id, i) => (i % 2 ? right : left).push(id));
    return [left, right];
  }

  // ---------------------------------------------------------------- state
  // Applies a state result. With fx false (time travel, replays) nothing animates.
  update(st, fx = true, now = performance.now()) {
    if (!st) return;
    const prevCut = this.cut;
    this.cut = new Set((st.cut_links || []).map(([a, b]) => a + ">" + b));
    if (fx) {
      for (const k of this.cut) if (!prevCut.has(k)) { const [a, b] = k.split(">").map(Number); this.tear(a, b, now); }
      if (prevCut.size && !this.cut.size) this.mend(now);
    }
    let maxEnd = 0;
    for (const n of st.nodes) for (const g of n.groups || []) if (g.name === this.focus) maxEnd = Math.max(maxEnd, g.log_end);
    this.maxEnd = maxEnd;
    this.scaleTarget = Math.max(120, maxEnd * 1.25);
    if (!fx) this.scale = this.scaleTarget;
    const events = [];
    for (const n of st.nodes) {
      const nd = this.nodes.get(n.id);
      if (!nd) continue;
      const g = (n.groups || []).find((x) => x.name === this.focus) || null;
      const was = nd.st;
      const wasG = nd.g;
      nd.st = n;
      nd.g = g;
      nd.groups = n.groups || [];
      if (!fx || !was) {
        nd.up = n.up;
        nd.gray = n.up ? 0 : 1;
        nd.crack = n.up ? 0 : 1;
        nd.core = g ? g.high_watermark : nd.core;
        nd.sap = g ? g.log_end - g.high_watermark : 0;
        nd.crown = g && g.role === "leader" ? 1 : 0;
        continue;
      }
      if (was.up && !n.up) { this.crash(nd, now); events.push({ kind: "crash", node: n.id }); }
      if (!was.up && n.up) { nd.restartT = now; this.restarted(nd, now); events.push({ kind: "restart", node: n.id }); }
      nd.up = n.up;
      if (g && wasG) {
        if (g.high_watermark > wasG.high_watermark) nd.pulseT = now;
        if (g.log_end < wasG.log_end) this.truncated(nd, g.log_end, wasG.log_end, now, n.incarnation === was.incarnation);
        if (g.role === "leader" && (wasG.role !== "leader" || g.term > wasG.term)) {
          nd.crownT = now;
          this.burst(nd, now);
          events.push({ kind: "elected", node: n.id, term: g.term, group: g.name });
        }
      }
      // elections in the other groups: a small flash on that group's badge
      for (const og of n.groups || []) {
        const pg = (was.groups || []).find((x) => x.name === og.name);
        if (pg && og.role === "leader" && (pg.role !== "leader" || og.term > pg.term) && og.name !== this.focus) {
          (nd.badgeT ||= {})[og.name] = now;
        }
      }
    }
    // isolation: a node cut off both ways from every other node drifts outward
    for (const nd of this.nodes.values()) {
      let all = true;
      for (const o of this.nodes.values()) if (o !== nd && !(this.cut.has(nd.id + ">" + o.id) && this.cut.has(o.id + ">" + nd.id))) all = false;
      nd.isoTarget = all && this.n > 1 ? 1 : 0;
      if (!fx) nd.iso = nd.isoTarget;
    }
    const dropped = (st.stats && st.stats.Dropped) || 0;
    if (fx && dropped > this.dropped) this.sparks(Math.min(8, dropped - this.dropped), now);
    this.dropped = dropped;
    this.net = st.network;
    this.now = st.now_ms;
    this.updateHits();
    return events;
  }

  setFocus(group) { this.focus = group; }

  // ---------------------------------------------------------------- events
  // Delivered events become particles that arrive at the event's virtual time.
  addEvents(events, travel, budget = 140) {
    if (this.reduced) {
      for (const e of events) this.glowFor(e);
      return;
    }
    const step = events.length > budget ? events.length / budget : 1;
    for (let i = 0; i < events.length; i += step) {
      const p = this.particleFor(events[Math.floor(i)], travel);
      if (p) this.parts.push(p);
    }
    if (this.parts.length > 900) this.parts.splice(0, this.parts.length - 900);
  }

  classify(e) {
    const t = e.text || "";
    if (e.kind === "peer") {
      const m = GROUP_RE.exec(t);
      const group = m ? m[1] : "";
      if (/^(PreVote|RequestVote|pre-vote reply|vote reply)/.test(t)) return { color: this.col.signal, r: 3.6, group, vote: true };
      if (/^AppendEntries reply/.test(t)) return { color: this.col["msg-2"], r: 2.2, group };
      if (/^AppendEntries/.test(t)) {
        const beat = /\b0 bytes of batches/.test(t);
        return { color: this.col.msg, r: beat ? 2.2 : 3.4, group, beat };
      }
      return { color: this.col["ink-dim"], r: 2, group };
    }
    if (e.kind === "request") return { color: this.col.client, r: /^Produce/.test(t) ? 3 : 2.2, client: true };
    if (e.kind === "response") return { color: this.col.client, r: 2, client: true };
    return null;
  }

  particleFor(e, travel) {
    const k = this.classify(e);
    if (!k) return null;
    let from, to;
    if (e.kind === "peer") {
      from = { n: e.from }; to = { n: e.node };
    } else if (e.kind === "request") {
      this.lastReq[e.client] = e.node;
      this.client(e.client);
      from = { c: e.client }; to = { n: e.node };
    } else if (e.kind === "response") {
      const node = this.lastReq[e.client];
      if (!node) return null;
      this.client(e.client);
      from = { n: node }; to = { c: e.client };
    }
    if (from.n && !this.nodes.has(from.n)) return null;
    if (to.n && !this.nodes.has(to.n)) return null;
    const dim = k.group && k.group !== this.focus;
    return { from, to, tA: e.t_ms, dur: travel, color: k.color, r: k.r * (dim ? 0.75 : 1), alpha: dim ? 0.38 : 1,
      beat: k.beat && !dim, vote: k.vote, started: false, wob: Math.random() * TAU };
  }

  glowFor(e) {
    if (e.kind === "peer" && e.from) {
      const nd = this.nodes.get(e.from);
      if (nd) nd.glow = performance.now();
    }
  }

  // ---------------------------------------------------------------- hooks
  newNode() {}
  layout() {}
  layoutClients() {}
  updateHits() {}
  crash() {}
  restarted() {}
  burst() {}
  truncated() {}
  tear() {}
  mend() {}
  sparks() {}
}
