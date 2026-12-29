// The 3D stage. Each broker is a tower that is its log: one ring holds a fixed
// number of records of the Raft group in focus, and each arc of a ring is a run of
// records, coloured by the leader epoch that wrote it (from the simulator's `log`
// results). Arcs below the high watermark are solid; above it they are pale ghosts,
// written and not yet committed; a truncated tail breaks off and falls. The
// leader wears a halo, messages are comets on the links, and a cut link is cut.
//
// Everything drawn comes from the simulator's `state`, `events` and `log` results;
// model.js says which two things are inferred.

import { ClusterModel, ROLE_LABEL, TAU, lerp, clamp, ease, back, niceUnit, rgb, epochColor } from "./model.js";
import { perspective, lookAt, multiply, program, Instanced, washerMesh, wallMesh, quadMesh, Bloom, fullscreenVS } from "./gl.js";

const RING_H = 0.15, RING_STEP = 0.205, PLATE_H = 0.2;
const R_IN = 0.78, R_OUT = 1.3;
const REACH = 1.75; // links and messages stop this far short of a tower's centre
const MAX_RINGS = 26;
const FRONT = Math.PI / 2; // a ring starts facing the camera
const FOV = (30 * Math.PI) / 180;
const LINK_Y = 1.15;

// ---------------------------------------------------------------- shaders
const ARC_VS = `
layout(location=0) in vec3 aGeo; layout(location=1) in vec4 iPos; layout(location=2) in vec4 iShape;
layout(location=3) in vec4 iColor; layout(location=4) in vec4 iExtra;
uniform mat4 uVP; uniform float uMirror;
out vec3 vN; out vec3 vW; out vec3 vLocal; out float vAng; out float vAO;
flat out vec4 vColor; flat out vec4 vExtra; flat out float vEm; flat out int vFace;
void main(){
  float ang = mix(iShape.x, iShape.y, aGeo.x);
  float rIn = iShape.z, rOut = iShape.w, h = iExtra.x;
  float c = min(0.045, min(h * 0.3, (rOut - rIn) * 0.25));
  int p = int(aGeo.y + 0.5), f = int(aGeo.z + 0.5);
  vec2 q = p == 0 ? vec2(rIn, 0.0) : p == 1 ? vec2(rOut - c, 0.0) : p == 2 ? vec2(rOut, c)
         : p == 3 ? vec2(rOut, h - c) : p == 4 ? vec2(rOut - c, h) : vec2(rIn, h);
  vec3 dir = vec3(cos(ang), 0.0, sin(ang));
  vec3 pos = iPos.xyz + dir * q.x + vec3(0.0, q.y, 0.0);
  const float S = 0.7071;
  vec3 n = f == 0 ? vec3(0,1,0) : f == 1 ? dir * S + vec3(0, S, 0) : f == 2 ? dir : f == 3 ? dir * S - vec3(0, S, 0)
     : f == 4 ? vec3(0,-1,0) : f == 5 ? -dir : f == 6 ? vec3(sin(iShape.x), 0.0, -cos(iShape.x)) : vec3(-sin(iShape.y), 0.0, cos(iShape.y));
  if (uMirror < 0.0) { pos.y = -pos.y - 0.04; n.y = -n.y; }
  vN = n; vFace = f; vW = pos; vAng = ang; vLocal = vec3(dir.x * q.x, q.x / max(rOut, 0.001), dir.z * q.x);
  vAO = h > 0.0 ? q.y / h : 1.0;
  vColor = iColor; vExtra = iExtra; vEm = iPos.w;
  gl_Position = uVP * vec4(pos, 1.0);
}`;
const ARC_FS = `
in vec3 vN; in vec3 vW; in vec3 vLocal; in float vAng; in float vAO;
flat in vec4 vColor; flat in vec4 vExtra; flat in float vEm; flat in int vFace;
uniform vec3 uEye, uAsh, uTick; uniform float uTime, uDark, uMirror;
out vec4 o;
void main(){
  vec3 n = normalize(vN), v = normalize(uEye - vW);
  vec3 L = normalize(vec3(uMirror < 0.0 ? -0.45 : -0.45, uMirror < 0.0 ? -0.8 : 0.8, 0.42));
  float key = max(dot(n, L), 0.0), hemi = 0.5 + 0.5 * (uMirror < 0.0 ? -n.y : n.y);
  float rim = pow(clamp(1.0 - dot(n, v), 0.0, 1.0), 3.0);
  vec3 base = mix(vColor.rgb, uAsh, vExtra.z * 0.85);
  bool side = vFace == 2 || vFace == 5;
  float ao = side ? mix(0.68, 1.0, smoothstep(0.0, 0.8, vAO)) : 1.0;
  vec3 col = uDark > 0.5
    ? base * (0.16 + 0.22 * hemi + 0.62 * key) * ao + vec3(rim * 0.13)
    : base * (0.58 + 0.2 * hemi + 0.3 * key) * ao;
  col += base * vEm;
  float a = vColor.a;
  int mode = int(vExtra.y + 0.5);
  if (mode == 1) {
    float stripe = smoothstep(0.35, 0.65, abs(fract(vAng * 9.0 / 6.2831853 + vW.y * 1.7 - uTime * 0.35) - 0.5) * 2.0);
    // see-through, and dim on black so a long uncommitted tail never burns white
    col = uDark > 0.5 ? base * 0.55 : mix(base, vec3(1.0), 0.3);
    a *= (uDark > 0.5 ? 0.6 : 1.0) * (0.1 + 0.24 * stripe + 0.3 * rim + (vFace == 0 ? 0.05 : 0.0));
  } else if (mode == 2) {
    if (fract(vAng / 6.2831853 * vExtra.w + uTime * 0.2) > 0.55) discard;
    col = base * (1.0 + vEm);
  } else if (mode == 3) {
    if (vFace == 0) {
      float r = vLocal.y, fw = fwidth(r) * 1.2;
      float c1 = 1.0 - smoothstep(0.0, fw, abs(r - 0.42));
      float c2 = 1.0 - smoothstep(0.0, fw, abs(r - 0.9));
      float tk = step(abs(fract(vAng / 6.2831853 * 60.0 + 0.5) - 0.5), 0.14) * step(0.76, r) * step(r, 0.86);
      col = mix(col, uTick, clamp(c1 * 0.2 + c2 * 0.3 + tk * 0.55, 0.0, 1.0) * (1.0 - vExtra.z * 0.6));
    } else if (vFace == 1) col += vec3(uDark > 0.5 ? 0.12 : 0.1);
  } else {
    vec3 h = normalize(L + v);
    col += vec3(pow(max(dot(n, h), 0.0), 56.0)) * (uDark > 0.5 ? 0.22 : 0.4) * (1.0 - vExtra.z);
    if (vFace == 1) col += vec3(uDark > 0.5 ? 0.07 : 0.15) * (1.0 - vExtra.z);
    if (vFace == 3) col *= 0.82;
  }
  if (uMirror < 0.0) a *= 0.3 * clamp(1.0 + vW.y * 0.45, 0.0, 1.0);
  o = vec4(col, a);
}`;

const WALL_VS = `
layout(location=0) in vec2 aP; layout(location=1) in vec4 iPos; layout(location=2) in vec4 iShape; layout(location=3) in vec4 iColor;
uniform mat4 uVP; out vec2 vUv; out vec3 vN; out vec3 vW; flat out vec4 vColor; flat out float vMode;
void main(){
  float ang = aP.x * 6.2831853; float r = iShape.x;
  vec3 dir = vec3(cos(ang), 0.0, sin(ang));
  vec3 p = iPos.xyz + dir * r + vec3(0.0, aP.y * iShape.y, 0.0);
  vUv = aP; vN = dir; vW = p; vColor = iColor; vMode = iShape.z;
  gl_Position = uVP * vec4(p, 1.0);
}`;
const WALL_FS = `
in vec2 vUv; in vec3 vN; in vec3 vW; flat in vec4 vColor; flat in float vMode;
uniform vec3 uEye; uniform float uTime; out vec4 o;
void main(){
  vec3 v = normalize(uEye - vW); float facing = abs(dot(normalize(vN), normalize(vec3(v.x, 0.0, v.z))));
  float a; vec3 c = vColor.rgb;
  if (vMode < 0.5) {
    a = pow(clamp(1.0 - vUv.y, 0.0, 1.0), 1.3) * (0.35 + 0.65 * facing) * (0.8 + 0.2 * sin(uTime * 2.0 - vUv.y * 9.0));
  } else if (vMode < 1.5) {
    float spark = step(0.965, fract(sin(dot(floor(vW * 9.0), vec3(12.9898, 78.233, 37.719))) * 43758.5453));
    a = (1.0 - facing) * 0.9 + 0.07 + spark * 0.5; a *= smoothstep(1.0, 0.8, vUv.y);
  } else {
    float gx = smoothstep(0.44, 0.5, abs(fract(vUv.x * 28.0) - 0.5));
    float gy = smoothstep(0.43, 0.5, abs(fract(vUv.y * 9.0 - uTime * 0.45) - 0.5));
    a = (max(gx, gy) * 0.55 + pow(clamp(1.0 - facing, 0.0, 1.0), 2.0) * 0.8 + 0.05) * smoothstep(1.0, 0.7, vUv.y);
  }
  o = vec4(c, a * vColor.a);
}`;

const FLOOR_VS = `layout(location=0) in vec2 aP; uniform mat4 uVP; out vec3 vW; void main(){ vW = vec3(aP.x * 34.0, -0.01, aP.y * 34.0); gl_Position = uVP * vec4(vW, 1.0); }`;
const FLOOR_FS = `
in vec3 vW; uniform vec3 uLine, uPool; uniform float uRc, uDark;
uniform vec4 uRip[8]; uniform vec3 uRipC[8]; uniform vec4 uSh[6]; uniform vec3 uLead; out vec4 o;
void main(){
  float r = length(vW.xz), ang = atan(vW.z, vW.x);
  float fw = max(fwidth(r), 0.001);
  float u = r / 1.25;
  float ring = 1.0 - smoothstep(0.0, fw * 1.2, abs(fract(u + 0.5) - 0.5) * 1.25);
  float major = step(mod(floor(u + 0.5), 4.0), 0.5);
  float aw = fw / max(r, 0.1) * 19.1;
  float tick = (1.0 - smoothstep(0.0, aw * 1.4, abs(fract(ang * 19.0985932 + 0.5) - 0.5))) * step(10.3, r) * step(r, 10.75);
  float dash = (1.0 - smoothstep(0.0, fw * 1.6, abs(r - uRc))) * step(0.5, fract(ang * uRc * 1.5));
  float fade = 1.0 - smoothstep(6.0, 17.0, r);
  float a = (ring * (0.045 + major * 0.07) + tick * 0.3 + dash * 0.28) * fade;
  vec3 col = uLine;
  // contact shadows, thrown a little away from the key light
  float sh = 0.0;
  for (int i = 0; i < 6; i++) {
    if (uSh[i].w <= 0.0) continue;
    float q = length(vW.xz - uSh[i].xy - vec2(0.4, -0.35)) / uSh[i].z;
    sh = max(sh, uSh[i].w * exp(-q * q * q * 1.25));
  }
  col = mix(col, vec3(0.0), sh / (sh + a + 0.0001)); a = a + sh * (1.0 - a);
  vec2 d = vW.xz - uLead.xy;
  float pool = exp(-dot(d, d) / 11.0) * uLead.z;
  col = mix(col, uPool, pool / (pool + a + 0.0001)); a = a + pool * (1.0 - a);
  for (int i = 0; i < 8; i++) {
    if (uRip[i].w <= 0.0) continue;
    float age = uRip[i].z, dd = length(vW.xz - uRip[i].xy), rad = 1.4 + age * 5.5;
    float band = smoothstep(0.42, 0.0, abs(dd - rad)) + smoothstep(rad, rad - 2.2, dd) * step(dd, rad) * 0.18;
    float ra = clamp(band * (1.0 - age) * uRip[i].w, 0.0, 1.0);
    col = mix(col, uRipC[i], ra / (ra + a + 0.0001)); a = a + ra * (1.0 - a);
  }
  o = vec4(col, a);
}`;

const SKY_FS = `
in vec2 vUv; uniform vec3 uTop, uBottom, uGlow; uniform vec2 uCenter; uniform float uAspect, uDark; out vec4 o;
void main(){
  vec2 d = (vUv - uCenter) * vec2(uAspect, 1.0);
  vec3 c = mix(uBottom, uTop, smoothstep(0.0, 1.05, vUv.y));
  c = mix(c, uGlow, exp(-dot(d, d) * 2.6) * mix(0.7, 0.5, uDark));
  o = vec4(c, 1.0);
}`;

const SPRITE_VS = `
layout(location=0) in vec2 aP; layout(location=1) in vec4 iPos; layout(location=2) in vec4 iColor; layout(location=3) in vec4 iParam;
uniform mat4 uVP; uniform vec3 uRight, uUp; out vec2 vUv; flat out vec4 vColor; flat out float vShape;
void main(){
  float s = sin(iParam.y), c = cos(iParam.y);
  vec2 q = vec2(c * aP.x - s * aP.y, s * aP.x + c * aP.y);
  vec3 p = iPos.xyz + (uRight * q.x + uUp * q.y) * iPos.w;
  vUv = aP; vColor = iColor; vShape = iParam.x;
  gl_Position = uVP * vec4(p, 1.0);
}`;
const SPRITE_FS = `
in vec2 vUv; flat in vec4 vColor; flat in float vShape; uniform float uDark; out vec4 o;
void main(){
  float d = length(vUv), fw = fwidth(d); vec3 c = vColor.rgb; float a;
  if (vShape < 0.5) {
    float core = 1.0 - smoothstep(0.26, 0.26 + fw, d);
    a = max(core, exp(-d * d * 5.0) * 0.55 * (1.0 - smoothstep(0.8, 1.0, d)));
    c += vec3(core * 0.3 * uDark);
  } else if (vShape < 1.5) {
    a = step(max(abs(vUv.x), abs(vUv.y) * 2.2), 0.8);
  } else if (vShape < 2.5) {
    a = 1.0 - smoothstep(0.05, 0.05 + fw * 1.5, abs(d - 0.85));
  } else {
    a = 1.0 - smoothstep(0.9, 0.9 + fw, d);
  }
  float al = a * vColor.a;
  if (al < 0.004) discard;
  // premultiplied: glows add light in the dark theme, everything else covers
  o = vec4(c * al, al * (vShape < 0.5 ? 1.0 - 0.85 * uDark : 1.0));
}`;

const RIB_VS = `layout(location=0) in vec3 aP; layout(location=1) in vec4 aC; layout(location=2) in float aS; uniform mat4 uVP; out vec4 vC; out float vS; void main(){ vC = aC; vS = aS; gl_Position = uVP * vec4(aP, 1.0); }`;
const RIB_FS = `in vec4 vC; in float vS; out vec4 o; void main(){ o = vec4(vC.rgb, vC.a * (1.0 - vS * vS)); }`;

const unit3 = (c) => { const [r, g, b] = rgb(c); return [r / 255, g / 255, b / 255]; };
const mix3 = (a, b, t) => [lerp(a[0], b[0], t), lerp(a[1], b[1], t), lerp(a[2], b[2], t)];
const smooth = (t) => t * t * (3 - 2 * t);
const lerpAngle = (a, b, t) => a + Math.atan2(Math.sin(b - a), Math.cos(b - a)) * t;

export class Scene3D extends ClusterModel {
  constructor(canvas, hits, cb) {
    super(hits, cb);
    this.c = canvas;
    this.stage = canvas.parentElement;
    const gl = canvas.getContext("webgl2", { antialias: false, alpha: false, depth: false, powerPreference: "high-performance", preserveDrawingBuffer: false });
    if (!gl) throw new Error("WebGL2 is not available");
    this.gl = gl;
    this.labels = document.createElement("div");
    this.labels.className = "lab3";
    this.labels.setAttribute("aria-hidden", "true");
    this.stage.insertBefore(this.labels, hits);
    this.proj = new Float32Array(16);
    this.view = new Float32Array(16);
    this.vp = new Float32Array(16);
    this.right = [1, 0, 0];
    this.upv = [0, 1, 0];
    this.eye = [0, 8, 24];
    this.cam = null;
    this.user = { yaw: 0, pitch: 0 };
    this.tour = 0;
    this.inset = { l: 0, r: 0, t: 0, b: 0 };
    this.ripples = [];
    this.shards = [];
    this.unit = 1;
    this.topH = 2;
    this.shakeT = -1e9;
    this.flash = 0;
    this.flashColor = [1, 0.3, 0.3];
    this.quality = 1;
    this.slow = 0;
    this.frames = 0;
    this.visible = true;
    this.reveal = 1;
    this.tourSeen = 0;
    this.scrolledAt = 0;
    this.heroBottom = 0;
    this.lead = [0, 0, 0];
    this.initGL();
    this.readColors();
    this.bindPointer();
    new ResizeObserver(() => this.resize()).observe(this.stage);
    new IntersectionObserver((es) => { this.visible = es[0].isIntersecting; }).observe(canvas);
    canvas.addEventListener("webglcontextlost", (e) => { e.preventDefault(); this.lost = true; });
    canvas.addEventListener("webglcontextrestored", () => { this.lost = false; this.initGL(); this.resize(); });
    this.resize();
    // until the simulator drives the stage, keep the floor alive behind the loader
    let last = performance.now();
    const idle = (t) => {
      if (this.driven) return;
      this.render(0, t - last);
      last = t;
      requestAnimationFrame(idle);
    };
    requestAnimationFrame(idle);
  }

  initGL() {
    const gl = this.gl;
    this.prog = {
      arc: program(gl, ARC_VS, ARC_FS),
      wall: program(gl, WALL_VS, WALL_FS),
      floor: program(gl, FLOOR_VS, FLOOR_FS),
      sky: program(gl, fullscreenVS, SKY_FS),
      sprite: program(gl, SPRITE_VS, SPRITE_FS),
      rib: program(gl, RIB_VS, RIB_FS),
    };
    const washer = washerMesh(60);
    this.solid = new Instanced(gl, washer, 3, 4, 2600);
    this.glass = new Instanced(gl, washer, 3, 4, 1400);
    this.walls = new Instanced(gl, wallMesh(56, 1), 2, 3, 48);
    this.sprites = new Instanced(gl, quadMesh(), 2, 3, 7000);
    this.floor = gl.createVertexArray();
    gl.bindVertexArray(this.floor);
    const fb = gl.createBuffer();
    gl.bindBuffer(gl.ARRAY_BUFFER, fb);
    gl.bufferData(gl.ARRAY_BUFFER, quadMesh(), gl.STATIC_DRAW);
    gl.enableVertexAttribArray(0);
    gl.vertexAttribPointer(0, 2, gl.FLOAT, false, 0, 0);
    // ribbons: links and cords, rebuilt each frame
    this.ribData = new Float32Array(60000);
    this.ribN = 0;
    this.strips = [];
    this.rib = gl.createVertexArray();
    gl.bindVertexArray(this.rib);
    this.ribBuf = gl.createBuffer();
    gl.bindBuffer(gl.ARRAY_BUFFER, this.ribBuf);
    gl.bufferData(gl.ARRAY_BUFFER, this.ribData.byteLength, gl.DYNAMIC_DRAW);
    for (const [loc, size, off] of [[0, 3, 0], [1, 4, 12], [2, 1, 28]]) {
      gl.enableVertexAttribArray(loc);
      gl.vertexAttribPointer(loc, size, gl.FLOAT, false, 32, off);
    }
    gl.bindVertexArray(null);
    this.bloom = new Bloom(gl);
  }

  readColors() {
    super.readColors();
    const c = this.col;
    this.f = {
      signal: unit3(c.signal), ok: unit3(c.ok), fault: unit3(c.fault), frost: unit3(c.frost), mud: unit3(c.mud),
      ash: unit3(c.ash), ink: unit3(c.ink), dim: unit3(c["ink-dim"]), plate: unit3(c.bark), floor: unit3(c.floor),
      top: unit3(c["sky-top"]), bottom: unit3(c["sky-bottom"]),
    };
    this.epochCache = [];
  }

  // ---------------------------------------------------------------- layout
  resize() {
    const r = this.stage.getBoundingClientRect();
    const dpr = Math.min(this.quality < 1 ? 1 : 1.5, window.devicePixelRatio || 1);
    this.w = Math.max(10, r.width);
    this.h = Math.max(10, r.height);
    this.c.width = Math.round(this.w * dpr);
    this.c.height = Math.round(this.h * dpr);
    this.dpr = dpr;
    if (!this.lost) this.bloom.resize(this.c.width, this.c.height, this.quality >= 1 ? (dpr >= 1.4 ? 2 : 4) : 0);
    const cs = getComputedStyle(this.stage);
    for (const k of ["l", "r", "t", "b"]) this.inset[k] = parseFloat(cs.getPropertyValue("--" + k)) || 0;
    const head = document.querySelector(".hero-head");
    this.heroBottom = head ? head.getBoundingClientRect().bottom - r.top + Math.min(scrollY, this.h) : 0;
  }

  // the one orchestrated moment: the towers build up, ring on ring
  assemble() {
    if (!this.reduced) this.revealAt = performance.now();
  }

  freeRect() {
    const { l, r, t, b } = this.inset;
    return { x0: l, y0: t, x1: this.w - r, y1: this.h - b };
  }

  setCluster(n) {
    this.labels.textContent = "";
    this.shards = [];
    this.ripples = [];
    this.unit = 1;
    this.topH = 2;
    super.setCluster(n);
    // the camera flies in the first time a cluster appears
    if (!this.hadCluster) { this.hadCluster = true; this.cam = null; }
  }

  newNode(nd) {
    nd.epochs = [];
    nd.x = 0;
    nd.z = 0;
    nd.a = 0;
    nd.el = document.createElement("div");
    nd.el.className = "nlabel";
    this.labels.appendChild(nd.el);
  }

  layout() {
    if (!this.n) return;
    this.rc = this.n >= 5 ? 6.3 : 4.35;
    let k = 0;
    for (const nd of this.nodes.values()) {
      nd.a = -Math.PI / 2 + (k++ / this.n) * TAU;
      nd.x = Math.cos(nd.a) * this.rc;
      nd.z = Math.sin(nd.a) * this.rc;
    }
    this.layoutClients();
  }

  layoutClients() {
    if (!this.rc) return;
    const [left, right] = this.sides();
    for (const [list, side] of [[left, -1], [right, 1]]) {
      list.forEach((id, i) => {
        const c = this.clients.get(id);
        const f = list.length > 1 ? i / (list.length - 1) : 0.5;
        c.tx = side * (this.rc + 1.9 + Math.sin(f * Math.PI) * 0.9);
        c.tz = lerp(-this.rc * 1.05, this.n >= 5 ? this.rc * 0.3 : 0, f);
        if (c.px === undefined) { c.px = c.tx; c.pz = c.tz; }
        if (!c.el) {
          c.el = document.createElement("div");
          c.el.className = "cchip";
          this.labels.appendChild(c.el);
        }
      });
    }
  }

  // ---------------------------------------------------------------- the log
  setFocus(group) {
    if (group !== this.focus) for (const nd of this.nodes.values()) nd.epochs = [];
    this.focus = group;
  }

  // rings: {group, nodes: {id: [[from, to, epoch], ...] | null}}. A node that is
  // down sends null and keeps what it had: the log is still on its disk. Offsets
  // past the new end are kept too, so a truncated tail can fall in its colours.
  setRings(rings, replace = false) {
    if (!rings || rings.group !== this.focus) return;
    for (const [id, runs] of Object.entries(rings.nodes)) {
      const nd = this.nodes.get(Number(id));
      if (!nd || !runs) continue;
      if (replace || !runs.length) { if (replace) nd.epochs = runs.map((r) => r.slice()); continue; }
      const from = runs[0][0], to = runs[runs.length - 1][1];
      const kept = [];
      for (const [s, e, ep] of nd.epochs) {
        if (s < from) kept.push([s, Math.min(e, from), ep]);
        if (e > to) kept.push([Math.max(s, to), e, ep]);
      }
      nd.epochs = kept.concat(runs.map((r) => r.slice())).sort((a, b) => a[0] - b[0]);
    }
  }

  // the arcs of records [lo, hi): known runs, and epoch 0 where none is known
  runsIn(nd, lo, hi, out) {
    out.length = 0;
    let at = lo;
    for (const [s, e, ep] of nd.epochs) {
      if (e <= at) continue;
      if (s >= hi) break;
      if (s > at) out.push([at, Math.min(s, hi), 0]);
      const from = Math.max(s, at), to = Math.min(e, hi);
      if (to > from) out.push([from, to, ep]);
      at = Math.max(at, to);
      if (at >= hi) break;
    }
    if (at < hi) out.push([at, hi, 0]);
    return out;
  }

  // ---------------------------------------------------------------- effects
  ripple(x, z, color, strength = 1, dur = 1300) {
    this.ripples.push({ x, z, color, strength, t0: performance.now(), dur });
    if (this.ripples.length > 8) this.ripples.shift();
  }
  spray(x, y, z, color, n, { speed = 3, up = 2, grav = 6, size = 0.12, shape = 1, dur = 1000 } = {}) {
    if (this.reduced) return;
    const now = performance.now();
    for (let i = 0; i < n; i++) {
      const a = Math.random() * TAU, v = speed * (0.35 + Math.random() * 0.65);
      this.fx.push({ x: x + Math.cos(a) * 0.9, y: y + Math.random() * 0.8, z: z + Math.sin(a) * 0.9, vx: Math.cos(a) * v, vy: up * Math.random(), vz: Math.sin(a) * v,
        grav, color, size: size * (0.6 + Math.random() * 0.8), shape, rot: Math.random() * TAU, t0: now, dur: dur * (0.6 + Math.random() * 0.7) });
    }
    if (this.fx.length > 700) this.fx.splice(0, this.fx.length - 700);
  }
  stamp(nd, text) {
    const s = document.createElement("div");
    s.className = "stamp";
    s.innerHTML = "<span></span>";
    s.firstChild.textContent = text;
    this.labels.appendChild(s);
    nd.stamp?.remove();
    nd.stamp = s;
    setTimeout(() => { s.remove(); if (nd.stamp === s) nd.stamp = null; }, 1800);
  }
  crash(nd, now) {
    nd.crashT = now;
    this.stamp(nd, (nd.downMode || "crash").replace(/^./, (c) => c.toUpperCase()));
    this.ripple(nd.x, nd.z, this.f.fault, 1);
    this.spray(nd.x, 1, nd.z, this.f.fault, 40, { speed: 4, up: 4.5 });
    this.spray(nd.x, 1.4, nd.z, this.f.dim, 24, { speed: 2.4, up: 3, size: 0.18 });
    if (!this.reduced) { this.shakeT = now; this.cb.shake?.(); }
  }
  restarted(nd) { this.ripple(nd.x, nd.z, this.f.ok, 0.9); }
  burst(nd) {
    this.ripple(nd.x, nd.z, this.f.signal, 1);
    this.spray(nd.x, this.topOf(nd) + 0.4, nd.z, this.f.signal, 34, { speed: 1.8, up: 3.5, grav: 3, shape: 0, size: 0.16 });
  }
  truncated(nd, to, from, now) {
    nd.truncT = now;
    const u = this.unit, runs = [];
    const first = Math.floor(to / u), last = Math.min(first + 14, Math.ceil(from / u));
    for (let i = first; i < last; i++) {
      for (const [s, e, ep] of this.runsIn(nd, Math.max(i * u, to), Math.min((i + 1) * u, from), runs)) {
        this.shards.push({ nd, y: PLATE_H + i * RING_STEP, a0: FRONT + ((s - i * u) / u) * TAU, a1: FRONT + ((e - i * u) / u) * TAU,
          color: mix3(this.epochRgb(ep || 1), this.f.fault, 0.55), t0: now + (last - i) * 45,
          vx: (Math.random() - 0.5) * 3, vz: (Math.random() - 0.5) * 3, dur: 1300 });
      }
    }
    if (this.shards.length > 240) this.shards.splice(0, this.shards.length - 240);
    this.ripple(nd.x, nd.z, this.f.fault, 0.6);
    // forget what was cut off, so new records there take their own epoch
    nd.epochs = nd.epochs.filter((r) => r[0] < to).map(([s, e, ep]) => [s, Math.min(e, to), ep]);
  }
  midpoint(a, b) { return [(a.x + b.x) / 2 * 1.12, (a.z + b.z) / 2 * 1.12]; }
  tear(a, b) {
    const na = this.nodes.get(a), nb = this.nodes.get(b);
    if (!na || !nb) return;
    const [x, z] = this.midpoint(na, nb);
    this.spray(x, LINK_Y + 1.2, z, this.f.fault, 7, { speed: 2.5, up: 2, shape: 0, size: 0.13, dur: 700 });
  }
  mend() { this.mendT = performance.now(); this.ripple(0, 0, this.f.ok, 0.8); }
  sparks(n) {
    const links = [];
    for (const k of this.cut) { const [a, b] = k.split(">").map(Number); links.push([this.nodes.get(a), this.nodes.get(b)]); }
    if (!links.length) {
      const all = [...this.nodes.values()];
      for (let i = 0; i < all.length; i++) for (let j = i + 1; j < all.length; j++) links.push([all[i], all[j]]);
    }
    for (let i = 0; i < n && links.length; i++) {
      const [a, b] = links[Math.floor(Math.random() * links.length)];
      if (!a || !b) continue;
      const [x, z] = this.midpoint(a, b);
      this.spray(x, LINK_Y + 1.3, z, this.f.dim, 2, { speed: 1.2, up: 1, shape: 0, size: 0.08, dur: 450 });
    }
  }
  // The verdict lands: rings light for a pass, splinters for a violation.
  celebrate() {
    this.flash = 0.16;
    this.flashColor = this.f.ok;
    for (const nd of this.nodes.values()) {
      nd.pulseT = performance.now() + 100;
      this.ripple(nd.x, nd.z, this.f.ok, 1, 2000);
      this.spray(nd.x, this.topOf(nd), nd.z, this.f.ok, 46, { speed: 2.4, up: 5, grav: 3.4, shape: 0, size: 0.14, dur: 1900 });
    }
  }
  shatter() {
    this.flash = 0.26;
    this.flashColor = this.f.fault;
    this.shakeT = performance.now();
    for (const nd of this.nodes.values()) {
      this.ripple(nd.x, nd.z, this.f.fault, 1, 1700);
      this.spray(nd.x, 1.4, nd.z, this.f.fault, 30, { speed: 4.5, up: 4 });
    }
  }

  // ---------------------------------------------------------------- geometry
  topOf(nd) {
    const end = (nd.core + nd.sap) * this.reveal;
    return PLATE_H + Math.ceil(end / this.unit - 0.001) * RING_STEP;
  }
  // where the tower stands now: home, pushed out when isolated, dragged, shaking
  ground(nd) {
    const push = nd.iso * 1.2;
    let x = nd.x + Math.cos(nd.a) * push, z = nd.z + Math.sin(nd.a) * push;
    if (nd.dragOff) { x += nd.dragOff[0]; z += nd.dragOff[1]; }
    return [x + nd.off[0], z + nd.off[1]];
  }
  project(x, y, z) {
    const m = this.vp;
    const cx = m[0] * x + m[4] * y + m[8] * z + m[12];
    const cy = m[1] * x + m[5] * y + m[9] * z + m[13];
    const cw = m[3] * x + m[7] * y + m[11] * z + m[15];
    return [((cx / cw) * 0.5 + 0.5) * this.w, (0.5 - (cy / cw) * 0.5) * this.h, cw];
  }
  // the point of the horizontal plane at height y under a point of the stage
  unproject(sx, sy, y) {
    const nx = (sx / this.w) * 2 - 1, ny = 1 - (sy / this.h) * 2;
    const vx = (nx + this.proj[8]) / this.proj[0], vy = (ny + this.proj[9]) / this.proj[5];
    const V = this.view;
    const d = [V[0] * vx + V[1] * vy - V[2], V[4] * vx + V[5] * vy - V[6], V[8] * vx + V[9] * vy - V[10]];
    const t = (y - this.eye[1]) / (d[1] || -1e-6);
    return [this.eye[0] + d[0] * t, this.eye[2] + d[2] * t];
  }

  // ---------------------------------------------------------------- camera
  setCameraMatrices(cam) {
    const cp = Math.cos(cam.pitch);
    this.eye = [cam.tx + cam.dist * cp * Math.sin(cam.yaw), cam.ty + cam.dist * Math.sin(cam.pitch), cam.tz + cam.dist * cp * Math.cos(cam.yaw)];
    perspective(this.proj, FOV, this.w / this.h, 0.5, 260);
    this.proj[8] = (-2 * cam.ox) / this.w;
    this.proj[9] = (2 * cam.oy) / this.h;
    lookAt(this.view, this.eye, [cam.tx, cam.ty, cam.tz], this.right, this.upv);
    multiply(this.vp, this.proj, this.view);
  }
  // the distance and screen shift that fit `points` into `rect`
  solve({ points, target, yaw, pitch, rect }) {
    const cam = { tx: target[0], ty: target[1], tz: target[2], yaw, pitch, dist: 34, ox: 0, oy: 0 };
    let box;
    for (let i = 0; i < 4; i++) {
      this.setCameraMatrices(cam);
      let x0 = 1e9, y0 = 1e9, x1 = -1e9, y1 = -1e9;
      for (const p of points) {
        const [x, y] = this.project(p[0], p[1], p[2]);
        x0 = Math.min(x0, x); y0 = Math.min(y0, y); x1 = Math.max(x1, x); y1 = Math.max(y1, y);
      }
      box = [x0, y0, x1, y1];
      const s = Math.max((x1 - x0) / Math.max(120, rect.x1 - rect.x0), (y1 - y0) / Math.max(120, rect.y1 - rect.y0));
      cam.dist = clamp(cam.dist * s, 7, 120);
    }
    cam.ox = (rect.x0 + rect.x1) / 2 - (box[0] + box[2]) / 2;
    cam.oy = (rect.y0 + rect.y1) / 2 - (box[1] + box[3]) / 2;
    return cam;
  }
  towerPoints(nd, into, lo = 0, top = this.topH) {
    const [x, z] = this.ground(nd);
    for (const [dx, dz] of [[-1.75, 0], [1.75, 0], [0, -1.75], [0, 1.75]]) into.push([x + dx, lo, z + dz]);
    into.push([x - 1.35, top + 1, z], [x + 1.35, top + 1, z], [x, top + 1.3, z]);
    return into;
  }
  overview(yaw, pitch, rect, clients = true) {
    const points = [];
    for (const nd of this.nodes.values()) this.towerPoints(nd, points, -0.3);
    if (clients) for (const c of this.clients.values()) if (c.px !== undefined) points.push([c.px, 1, c.pz]);
    if (!points.length) points.push([-6, 0, -5], [6, 0, 5], [0, 4, 0]);
    return this.solve({ points, target: [0, this.topH * 0.35, 0], yaw, pitch, rect });
  }
  pick(leader) {
    const all = [...this.nodes.values()];
    const lead = all.find((n) => n.up && n.g && n.g.role === "leader");
    if (leader) return lead || all[0];
    return all.find((n) => n.up && n !== lead && n.z > -1) || all.find((n) => n !== lead) || all[0];
  }
  // 0 the hero, 1 the console, then the tour: 2 one tower, 3 the leader,
  // 4 the leader's tail, 5 from above
  beat(i, now) {
    const drift = (period, amp) => (this.reduced ? 0 : Math.sin(now / period) * amp);
    if (!this.n) return this.overview(0, 0.3, this.freeRect());
    if (i === 0) {
      const y0 = clamp(this.heroBottom + 12, this.h * 0.3, this.h * 0.56);
      return this.overview(this.user.yaw + drift(9000, 0.26), clamp(0.2 + this.user.pitch, 0.08, 1.1),
        { x0: this.w * 0.05, y0, x1: this.w * 0.95, y1: this.h - 92 }, false);
    }
    if (i === 1) return this.overview(this.user.yaw + drift(5200, 0.035), clamp(0.46 + this.user.pitch, 0.12, 1.25), this.freeRect());
    const narrow = this.w < 920;
    const rect = { x0: narrow ? 20 : this.w * 0.44, y0: narrow ? 20 : this.h * 0.1, x1: this.w - 30, y1: this.h * (narrow ? 0.6 : 0.9) };
    if (i >= 5) return this.overview(0.62 + drift(5200, 0.07), 1.02, rect);
    const nd = this.pick(i > 2);
    const [x, z] = this.ground(nd);
    const face = Math.atan2(x, z);
    const top = this.topOf(nd);
    if (i === 2) return this.solve({ points: this.towerPoints(nd, [], -0.2, top), target: [x, top * 0.5, z], yaw: face * 0.75 + 0.2, pitch: 0.16, rect });
    if (i === 3) return this.solve({ points: this.towerPoints(nd, [], Math.max(0, top - 2.4), top + 0.2), target: [x, top, z], yaw: face - 0.5, pitch: 0.34, rect });
    return this.solve({ points: this.towerPoints(nd, [], Math.max(0, top - 4), top + 0.3), target: [x, top * 0.8, z], yaw: face + 0.55, pitch: 0.68, rect });
  }
  camera(now, dt) {
    const t = clamp(this.tour, 0, 5), i = Math.floor(t), f = smooth(t - i);
    const a = this.beat(i, now);
    let goal = a;
    if (f > 0.001) {
      const b = this.beat(Math.min(5, i + 1), now);
      goal = {};
      for (const k of ["tx", "ty", "tz", "pitch", "dist", "ox", "oy"]) goal[k] = lerp(a[k], b[k], f);
      goal.yaw = lerpAngle(a.yaw, b.yaw, f);
    }
    if (!this.cam) this.cam = this.reduced ? { ...goal } : { ...goal, dist: goal.dist * 1.35, pitch: 0.75, yaw: goal.yaw - 0.5 };
    if (Math.abs(this.tour - this.tourSeen) > 0.0005) this.scrolledAt = now;
    this.tourSeen = this.tour;
    const settle = this.drag && this.drag.kind === "orbit" ? 60 : now - this.scrolledAt < 250 ? 80 : 240;
    const k = this.reduced ? 1 : 1 - Math.exp(-dt / settle);
    const c = this.cam;
    for (const key of ["tx", "ty", "tz", "pitch", "dist", "ox", "oy"]) c[key] = lerp(c[key], goal[key], k);
    c.yaw = lerpAngle(c.yaw, goal.yaw, k);
    const s = (now - this.shakeT) / 450;
    if (s < 1 && !this.reduced) {
      const amp = (1 - s) * 0.22;
      this.setCameraMatrices({ ...c, tx: c.tx + Math.sin(s * 60) * amp, ty: c.ty + Math.cos(s * 47) * amp * 0.6 });
    } else this.setCameraMatrices(c);
  }
  setTour(p) { this.tour = p; }

  // ---------------------------------------------------------------- pointer
  bindPointer() {
    const stage = this.stage;
    const at = (e) => { const r = stage.getBoundingClientRect(); return [e.clientX - r.left, e.clientY - r.top]; };
    const ui = ".menu, .verdict, .peekbar, .hud > *, .loader, .toast";
    stage.addEventListener("pointerenter", () => { this.hover = true; });
    stage.addEventListener("pointerleave", () => { this.hover = false; });
    stage.addEventListener("pointerdown", (e) => {
      this.hintUntil = 0;
      if (e.button !== 0 || !this.n || this.tour > 1.2 || e.target.closest(ui)) return;
      const [x, y] = at(e);
      const hit = this.peeking ? null : this.hitTest(x, y);
      if (!hit) {
        this.cb.background?.();
        this.drag = { kind: "orbit", x0: x, y0: y, yaw: this.user.yaw, pitch: this.user.pitch, id: e.pointerId };
        stage.setPointerCapture(e.pointerId);
        return;
      }
      e.preventDefault();
      stage.setPointerCapture(e.pointerId);
      this.drag = { ...hit, x0: x, y0: y, moved: false, id: e.pointerId };
    });
    // on touch, a finger on a broker drags it; anywhere else it scrolls the page
    stage.addEventListener("touchstart", (e) => {
      if (this.tour > 1.2 || e.target.closest(ui)) return;
      const t = e.touches[0];
      const [x, y] = at(t);
      if (this.hitTest(x, y)) e.preventDefault();
    }, { passive: false });
    stage.addEventListener("pointermove", (e) => {
      const [x, y] = at(e);
      const d = this.drag;
      if (!d) {
        const h = this.tour > 1.2 || e.target.closest(ui) ? null : this.hitTest(x, y);
        stage.style.cursor = h ? (h.kind === "plug" ? "grab" : "pointer") : "";
        return;
      }
      const dx = x - d.x0, dy = y - d.y0;
      if (d.kind === "orbit") {
        this.user.yaw = d.yaw - dx * 0.006;
        this.user.pitch = clamp(d.pitch + dy * 0.004, -0.3, 0.8);
        stage.style.cursor = "grabbing";
        return;
      }
      if (Math.hypot(dx, dy) > 7) d.moved = true;
      if (!d.moved) return;
      stage.style.cursor = "grabbing";
      const nd = this.nodes.get(d.node);
      if (d.kind === "plug") d.plug = [dx, dy];
      else if (nd.up) {
        const a = this.unproject(d.x0, d.y0, 1), b = this.unproject(x, y, 1);
        const wx = b[0] - a[0], wz = b[1] - a[1], len = Math.hypot(wx, wz);
        const k = len > 0 ? Math.min(len, 3.2) / len : 0;
        nd.dragOff = [wx * k, wz * k];
      }
    });
    const end = (e, cancel) => {
      const d = this.drag;
      if (!d || e.pointerId !== d.id) return;
      this.drag = null;
      stage.style.cursor = "";
      if (d.kind === "orbit") return;
      const nd = this.nodes.get(d.node);
      if (!d.moved) {
        if (!cancel) this.cb.menu(d.node);
        nd.dragOff = null;
        return;
      }
      const R = nd.box ? nd.box.r : 60;
      if (d.kind === "plug") {
        const pulled = d.plug && Math.hypot(...d.plug) > Math.max(40, R * 0.8);
        d.plug = null;
        if (pulled && !cancel) this.cb.plug(d.node);
        return;
      }
      const [x, y] = at(e);
      const off = nd.dragOff || [0, 0];
      nd.dragOff = null;
      nd.springFrom = off;
      nd.springT = performance.now();
      if (Math.hypot(x - d.x0, y - d.y0) > Math.max(56, R * 1.05) && !cancel) this.cb.isolate(d.node);
    };
    stage.addEventListener("pointerup", (e) => end(e, false));
    stage.addEventListener("pointercancel", (e) => end(e, true));
    stage.addEventListener("dblclick", (e) => { if (!e.target.closest(ui)) { const [x, y] = at(e); if (!this.hitTest(x, y)) { this.user.yaw = 0; this.user.pitch = 0; } } });
  }

  plugHome(nd) {
    const [x, z] = this.ground(nd);
    const side = nd.x < -0.5 ? Math.PI - 0.35 : nd.x > 0.5 ? 0.35 : -0.2; // on the outer side, clear of the labels
    const r = nd.up ? 2.5 : 3.0;
    return [x + Math.cos(side) * r, z + Math.sin(side) * r, side];
  }
  hitTest(x, y) {
    for (const nd of this.nodes.values()) if (nd.up && nd.plugAt && Math.hypot(x - nd.plugAt[0], y - nd.plugAt[1]) < 17) return { kind: "plug", node: nd.id };
    let best = null;
    for (const nd of this.nodes.values()) {
      const b = nd.box;
      if (b && x >= b.x0 && x <= b.x1 && y >= b.y0 && y <= b.y1 && (!best || b.depth < best.box.depth)) best = nd;
    }
    return best ? { kind: "node", node: best.id } : null;
  }
  anchor(id) {
    const b = this.nodes.get(id).box || { x0: 0, x1: this.w, y0: 0, y1: this.h, r: 40 };
    return { x: (b.x0 + b.x1) / 2, y: (b.y0 + b.y1) / 2, R: (b.x1 - b.x0) / 2 };
  }

  // The buttons over the towers move only when a tower really has, so that a
  // pointer (or a test) can settle on one while the camera drifts.
  updateHits() {
    for (const nd of this.nodes.values()) {
      const b = nd.box;
      if (b) {
        const s = nd.hit.style;
        const w = Math.max(44, b.x1 - b.x0), h = Math.max(44, b.y1 - b.y0);
        const x = (b.x0 + b.x1 - w) / 2, y = (b.y0 + b.y1 - h) / 2;
        const was = nd.hitAt;
        if (!was || Math.abs(was[0] - x) > 5 || Math.abs(was[1] - y) > 5 || Math.abs(was[2] - w) > 5 || Math.abs(was[3] - h) > 5) {
          nd.hitAt = [x, y, w, h];
          s.left = x + "px"; s.top = y + "px"; s.width = w + "px"; s.height = h + "px";
        }
      }
      const g = nd.g;
      const label = !nd.up ? `Node ${nd.id}, down. Open its menu to restart it.`
        : `Node ${nd.id}, ${g ? ROLE_LABEL[g.role] || g.role : "starting"} of ${this.focus}${g ? `, term ${g.term}, log end ${g.log_end}, high watermark ${g.high_watermark}` : ""}. Open its fault menu.`;
      if (nd.hit.getAttribute("aria-label") !== label) nd.hit.setAttribute("aria-label", label);
    }
  }

  // ---------------------------------------------------------------- frame
  draw(vnow, dtReal) {
    this.driven = true;
    const now = performance.now();
    const still = this.reduced;
    for (const nd of this.nodes.values()) {
      const k = still ? 1 : Math.min(1, dtReal / 260);
      const g = nd.g;
      nd.core = lerp(nd.core, g ? g.high_watermark : nd.core, k);
      nd.sap = lerp(nd.sap, g ? Math.max(0, g.log_end - g.high_watermark) : 0, k);
      nd.gray = lerp(nd.gray, nd.up ? 0 : 1, Math.min(1, dtReal / 380));
      nd.crown = lerp(nd.crown, g && nd.up && g.role === "leader" ? 1 : 0, Math.min(1, dtReal / 260));
      nd.iso = lerp(nd.iso, nd.isoTarget || 0, Math.min(1, dtReal / 500));
      nd.off = [0, 0];
      if (nd.crashT && now - nd.crashT < 500 && !still) {
        const t = (now - nd.crashT) / 500;
        nd.off = [Math.sin(t * 60) * 0.16 * (1 - t), Math.cos(t * 47) * 0.12 * (1 - t)];
      }
      if (nd.springFrom && !nd.dragOff) {
        const t = (now - nd.springT) / 700;
        if (t >= 1) nd.springFrom = null;
        else { const s = Math.exp(-5 * t) * Math.cos(t * 13); nd.off = [nd.off[0] + nd.springFrom[0] * s, nd.off[1] + nd.springFrom[1] * s]; }
      }
    }
    this.render(vnow, dtReal);
  }

  render(vnow, dt) {
    if (this.lost || !this.visible) return;
    const now = performance.now();
    dt = Math.min(100, dt || 16);
    // a slow machine gets fewer pixels
    if (this.driven && this.quality === 1 && ++this.frames > 90) {
      this.slow = lerp(this.slow, dt, 0.03);
      if (this.slow > 34) { this.quality = 0.5; this.resize(); }
    }
    let maxEnd = 0;
    for (const nd of this.nodes.values()) maxEnd = Math.max(maxEnd, nd.core + nd.sap);
    const need = niceUnit(maxEnd / MAX_RINGS);
    if (need > this.unit) this.unit = need;
    if (this.revealAt) {
      const k = (now - this.revealAt) / 2200;
      this.reveal = k >= 1 ? 1 : ease(k);
      if (k >= 1) this.revealAt = 0;
    }
    const want = Math.max(2.2, PLATE_H + Math.ceil(Math.max(maxEnd, this.maxEnd || 0) / this.unit) * RING_STEP);
    this.topH = lerp(this.topH, want, Math.min(1, dt / 700));
    this.camera(now, dt);
    this.solid.reset();
    this.glass.reset();
    this.walls.reset();
    this.sprites.reset();
    this.ribN = 0;
    this.strips.length = 0;
    this.buildLinks(now);
    for (const nd of this.nodes.values()) this.buildTower(nd, now, vnow);
    this.buildShards(now);
    this.buildClients(now);
    this.buildMessages(vnow, now);
    this.buildFx(now, dt);
    this.paint(now, dt);
    this.place(now);
  }

  arc(batch, x, y, z, a0, a1, rIn, rOut, h, color, alpha, emissive, mode, gray, param) {
    const o = batch.next();
    if (o < 0) return;
    const d = batch.data;
    d[o] = x; d[o + 1] = y; d[o + 2] = z; d[o + 3] = emissive;
    d[o + 4] = a0; d[o + 5] = a1; d[o + 6] = rIn; d[o + 7] = rOut;
    d[o + 8] = color[0]; d[o + 9] = color[1]; d[o + 10] = color[2]; d[o + 11] = alpha;
    d[o + 12] = h; d[o + 13] = mode; d[o + 14] = gray; d[o + 15] = param;
  }
  wall(x, y, z, r, h, mode, color, alpha) {
    const o = this.walls.next();
    if (o < 0) return;
    this.walls.data.set([x, y, z, 0, r, h, mode, 0, color[0], color[1], color[2], alpha], o);
  }
  sprite(x, y, z, size, color, alpha, shape = 0, rot = 0) {
    const o = this.sprites.next();
    if (o < 0) return;
    const d = this.sprites.data;
    d[o] = x; d[o + 1] = y; d[o + 2] = z; d[o + 3] = size;
    d[o + 4] = color[0]; d[o + 5] = color[1]; d[o + 6] = color[2]; d[o + 7] = alpha;
    d[o + 8] = shape; d[o + 9] = rot; d[o + 10] = 0; d[o + 11] = 0;
  }

  buildTower(nd, now, vnow) {
    const [x, z] = this.ground(nd);
    const f = this.f, u = this.unit, gray = nd.gray;
    const core = nd.core * this.reveal, end = (nd.core + nd.sap) * this.reveal;
    const crown = nd.crown * clamp((this.reveal - 0.7) / 0.3, 0, 1);
    const top = this.topOf(nd);
    const full = TAU + 0.0001;
    // the plate the tower stands on
    const glow = nd.glow && now - nd.glow < 300 ? 0.35 : 0;
    this.arc(this.solid, x, 0, z, 0, full, 0, R_OUT + 0.45, PLATE_H, f.plate, 1, glow, 3, gray * 0.5, 0);
    if (crown > 0.02) this.arc(this.solid, x, 0.02, z, 0, full, R_OUT + 0.47, R_OUT + 0.56, PLATE_H - 0.05, f.signal, 1, 0.12 * crown, 0, 0, 0);
    // the log
    const rings = Math.min(MAX_RINGS + 2, Math.ceil(end / u - 0.001));
    const pulse = clamp(1 - (now - nd.pulseT) / 320, 0, 1);
    const scan = (now - nd.restartT) / 1200;
    const runs = [];
    const lastCommitted = Math.ceil(core / u) - 1;
    for (let i = 0; i < rings; i++) {
      const lo = i * u, hi = Math.min(lo + u, end);
      const y = PLATE_H + i * RING_STEP * (1 - gray * 0.07);
      const jx = gray * Math.sin(i * 7.3 + nd.id) * 0.06, jz = gray * Math.cos(i * 5.1 + nd.id) * 0.06;
      const lit = scan < 1 ? clamp(1 - Math.abs(y - scan * top) * 2.5, 0, 1) : 0;
      for (const [s, e, ep] of this.runsIn(nd, lo, hi, runs)) {
        const color = this.epochRgb(ep || 1);
        const committedTo = Math.min(e, core);
        if (committedTo > s + 0.01) {
          const em = (i === lastCommitted ? pulse * 0.12 : 0) + lit * 0.5;
          this.arc(this.solid, x + jx, y, z + jz, FRONT + ((s - lo) / u) * TAU, FRONT + ((committedTo - lo) / u) * TAU + 0.004, R_IN, R_OUT, RING_H, color, 1, em, 0, gray, 0);
        }
        const from = Math.max(s, core);
        if (e > from + 0.01) {
          this.arc(this.glass, x + jx, y + 0.02, z + jz, FRONT + ((from - lo) / u) * TAU, FRONT + ((e - lo) / u) * TAU, R_IN - 0.04, R_OUT + 0.09, RING_H, color, 0.95, 0.2, 1, gray, 0);
        }
      }
    }
    if (rings === 0) this.arc(this.glass, x, PLATE_H, z, 0, full, R_OUT - 0.05, R_OUT, 0.03, f.dim, 0.5, 0, 2, gray, 24);
    // the high watermark: a fine hoop in the page's ink
    if (core > 0.5) {
      const hy = PLATE_H + Math.ceil(core / u - 0.001) * RING_STEP * (1 - gray * 0.07) - 0.045;
      this.arc(this.solid, x, hy, z, 0, full, R_OUT + 0.14, R_OUT + 0.17, 0.022, f.ink, 1, 0, 0, gray, 0);
    }
    const truncation = (now - nd.truncT) / 1200;
    if (truncation < 1) this.arc(this.glass, x, top + 0.05, z, 0, full, R_OUT + 0.1, R_OUT + 0.22, 0.04, f.fault, 1 - truncation, 0.6, 2, 0, 30);
    // the leader: a halo that drops in, and the light under it
    if (crown > 0.02) {
      const ct = (now - nd.crownT) / 800;
      const drop = ct < 1 && !this.reduced ? (1 - back(ct)) * 2.6 : 0;
      const hy = top + 0.72 + drop + (this.reduced ? 0 : Math.sin(now / 700) * 0.04);
      this.arc(this.solid, x, hy, z, 0, full, R_OUT - 0.2, R_OUT - 0.04, 0.09, f.signal, 1, 0.35 * crown, 0, 0, 0);
      this.arc(this.glass, x, hy + 0.02, z, 0, full, R_OUT + 0.14, R_OUT + 0.19, 0.025, f.signal, 0.8 * crown, 0.2, 2, 0, 18);
      this.wall(x, PLATE_H, z, R_OUT + 0.18, hy - PLATE_H + 0.1, 0, f.signal, (this.dark ? 0.12 : 0.07) * crown * (1 - 0.6 * nd.iso));
      this.lead = [x, z, crown];
    }
    const g = nd.g, st = nd.st;
    if (g && nd.up && (g.role === "candidate" || g.role === "pre-candidate")) {
      const a = g.role === "candidate" ? 1 : 0.6;
      this.arc(this.glass, x, top + 0.6, z, 0, full, R_OUT - 0.1, R_OUT + 0.04, 0.07, f.signal, a, 0.4, 2, 0, 12);
    }
    const vn = this.now ?? vnow;
    if (st && st.up && st.clock_stalled_until_ms > vn) this.wall(x, 0.1, z, R_OUT + 0.36, top + 0.8, 1, f.frost, 0.85);
    if (st && st.up && st.slow_disk_until_ms > vn) {
      this.arc(this.glass, x, 0.06, z, 0, full, R_OUT + 0.68, R_OUT + 0.82, 0.08, f.mud, 1, 0.5, 2, 0, 14);
      this.arc(this.glass, x, 0.34, z, 0, full, R_OUT + 0.68, R_OUT + 0.74, 0.05, f.mud, 0.7, 0.4, 2, 0, 9);
    }
    if (scan < 1) this.arc(this.glass, x, ease(scan) * (top + 0.4), z, 0, full, R_OUT + 0.12, R_OUT + 0.5, 0.03, f.ok, 1 - scan, 0.6, 0, 0, 0);
    if (nd.iso > 0.02) this.wall(x, 0, z, R_OUT + 0.95, top + 1.5, 2, f.fault, 0.42 * nd.iso);
    this.buildPlug(nd, x, z, now);
  }

  epochRgb(ep) {
    return this.epochCache[ep] ||= unit3(epochColor(ep));
  }

  // ---------------------------------------------------------------- ribbons
  // a camera-facing strip through `pts`; `color(i)` gives [r, g, b, a]
  strip(pts, width, color) {
    const d = this.ribData, start = this.ribN / 8;
    if (this.ribN + pts.length * 16 > d.length) return;
    const [ex, ey, ez] = this.eye;
    for (let i = 0; i < pts.length; i++) {
      const p = pts[i], q = pts[Math.min(pts.length - 1, i + 1)], o = pts[Math.max(0, i - 1)];
      const tx = q[0] - o[0], ty = q[1] - o[1], tz = q[2] - o[2];
      const vx = ex - p[0], vy = ey - p[1], vz = ez - p[2];
      let sx = ty * vz - tz * vy, sy = tz * vx - tx * vz, sz = tx * vy - ty * vx;
      const l = Math.hypot(sx, sy, sz) || 1;
      const w = width / l;
      sx *= w; sy *= w; sz *= w;
      const c = color(i);
      for (const side of [-1, 1]) {
        d[this.ribN++] = p[0] + sx * side; d[this.ribN++] = p[1] + sy * side; d[this.ribN++] = p[2] + sz * side;
        d[this.ribN++] = c[0]; d[this.ribN++] = c[1]; d[this.ribN++] = c[2]; d[this.ribN++] = c[3];
        d[this.ribN++] = side;
      }
    }
    this.strips.push([start, pts.length * 2]);
  }
  // a point of the arc from node a to node b, t in 0..1, `lane` to one side
  linkPoint(a, b, t, lane = 0) {
    const [ax, az] = this.ground(a), [bx, bz] = this.ground(b);
    const mx = (ax + bx) / 2, mz = (az + bz) / 2;
    const ol = Math.hypot(mx, mz) || 1;
    const qx = mx + (mx / ol) * 1.3, qz = mz + (mz / ol) * 1.3, qy = LINK_Y + 2.5;
    const u = 1 - t;
    let x = u * u * ax + 2 * u * t * qx + t * t * bx;
    const y = u * u * LINK_Y + 2 * u * t * qy + t * t * LINK_Y;
    let z = u * u * az + 2 * u * t * qz + t * t * bz;
    if (lane) {
      const dx = bx - ax, dz = bz - az, l = Math.hypot(dx, dz) || 1;
      x += (-dz / l) * lane; z += (dx / l) * lane;
    }
    return [x, y, z];
  }
  // the part of a link's parameter that lies inside a tower
  trim(a, b) {
    const [ax, az] = this.ground(a), [bx, bz] = this.ground(b);
    return clamp(REACH / (Math.hypot(bx - ax, bz - az) || 1), 0.05, 0.34);
  }
  linkRange(a, b, t0, t1, n, lane) {
    const pts = [];
    for (let i = 0; i <= n; i++) pts.push(this.linkPoint(a, b, lerp(t0, t1, i / n), lane));
    return pts;
  }
  buildLinks(now) {
    const all = [...this.nodes.values()];
    const mend = this.mendT ? clamp(1 - (now - this.mendT) / 900, 0, 1) : 0;
    const base = this.f.dim;
    let marks = 0;
    this.xmarks = [];
    for (let i = 0; i < all.length; i++) for (let j = i + 1; j < all.length; j++) {
      const a = all[i], b = all[j];
      const ab = this.cut.has(a.id + ">" + b.id), ba = this.cut.has(b.id + ">" + a.id);
      const stretch = Math.min(1, Math.max(Math.hypot(...(a.dragOff || [0, 0])), Math.hypot(...(b.dragOff || [0, 0]))) / 2.4);
      const alive = a.up && b.up;
      let color = mix3(base, this.f.fault, stretch);
      if (mend) color = mix3(color, this.f.ok, mend);
      const alpha = (alive ? 0.34 : 0.13) + mend * 0.5;
      const fade = (n, c, al) => (i) => [c[0], c[1], c[2], al * Math.min(1, Math.min(i, n - i) / 4)];
      if (ab && ba) {
        this.strip(this.linkRange(a, b, 0.1, 0.4, 14), 0.035, (k) => [...this.f.fault, 0.75 * (1 - k / 18)]);
        this.strip(this.linkRange(a, b, 0.6, 0.9, 14), 0.035, (k) => [...this.f.fault, 0.75 * (0.22 + k / 18)]);
        this.xmarks.push(this.linkPoint(a, b, 0.5));
        marks++;
        continue;
      }
      const tr = this.trim(a, b);
      this.strip(this.linkRange(a, b, tr, 1 - tr, 36), alive ? 0.03 + mend * 0.05 : 0.02, fade(36, color, alpha));
      for (const [cut, from, to] of [[ab, a, b], [ba, b, a]]) {
        if (!cut) continue;
        for (let s = 0; s < 9; s++) this.strip(this.linkRange(from, to, 0.14 + s * 0.082, 0.18 + s * 0.082, 2, 0.24), 0.04, () => [...this.f.fault, 0.9]);
        this.xmarks.push(this.linkPoint(from, to, 0.7, 0.24));
      }
    }
    return marks;
  }
  buildPlug(nd, x, z) {
    let [px, pz, side] = this.plugHome(nd);
    let py = 0.14;
    const d = this.drag && this.drag.node === nd.id && this.drag.kind === "plug" && this.drag.plug;
    let taut = 0;
    if (d) {
      const home = this.project(px, py, pz);
      [px, pz] = this.unproject(home[0] + d[0], home[1] + d[1], py);
      taut = Math.min(1, Math.hypot(...d) / 80);
    }
    const sx = x + Math.cos(side) * 1.74, sz = z + Math.sin(side) * 1.74;
    const pts = [];
    for (let i = 0; i <= 14; i++) {
      const t = i / 14, sag = Math.sin(t * Math.PI) * 0.5 * (1 - taut);
      pts.push([lerp(sx, px, t) + Math.cos(side + Math.PI / 2) * sag, 0.08, lerp(sz, pz, t) + Math.sin(side + Math.PI / 2) * sag]);
    }
    const color = nd.up ? mix3(this.f.dim, this.f.fault, taut) : this.f.ash;
    this.strip(pts, 0.045, () => [...color, 0.95]);
    this.arc(this.solid, px, 0.02, pz, 0, TAU, 0, 0.22, 0.2, nd.up ? this.f.ink : this.f.ash, 1, 0, 0, 0, 0);
    if (nd.up) this.arc(this.glass, px, 0.04, pz, 0, TAU, 0.34, 0.39, 0.02, color, 0.75, 0.3, 0, 0, 0);
    const s = this.project(px, 0.15, pz);
    nd.plugAt = [s[0], s[1]];
  }

  // ---------------------------------------------------------------- movers
  buildShards(now) {
    let n = 0;
    for (const s of this.shards) {
      const t = (now - s.t0) / s.dur;
      if (t >= 1) continue;
      this.shards[n++] = s;
      const [x, z] = this.ground(s.nd);
      const k = Math.max(0, t);
      this.arc(this.glass, x + s.vx * k, s.y + k * 1.4 - k * k * 4.2, z + s.vz * k, s.a0 + k * 1.3, s.a1 + k * 1.3, R_IN, R_OUT, RING_H, s.color, 1 - k, 0.5, 0, 0, 0);
    }
    this.shards.length = n;
  }
  buildClients(now) {
    const show = clamp(this.tour, 0.25, 1); // faint in the opening shot
    for (const c of this.clients.values()) {
      if (c.tx === undefined) continue;
      c.px = lerp(c.px, c.tx, 0.08);
      c.pz = lerp(c.pz, c.tz, 0.08);
      const flash = Math.max(0, 1 - (now - c.flash) / 400);
      this.sprite(c.px, 1, c.pz, 0.2, this.f.plate, 0.9 * show, 3);
      this.sprite(c.px, 1, c.pz, 0.23, flash > 0 ? this.f.ink : this.f.dim, (0.3 + flash * 0.6) * show, 2);
      this.arc(this.glass, c.px, 0.01, c.pz, 0, TAU, 0.14, 0.16, 0.01, this.f.dim, (0.3 + flash * 0.4) * show, 0, 0, 0, 0);
    }
  }
  // where a message starts or ends: a client, or the near side of a tower
  endpoint(e, other) {
    if (e.n) {
      const nd = this.nodes.get(e.n);
      const [x, z] = this.ground(nd);
      // client 0 arrives without an id (Go omits zero values), so test for a node
      const c = other && !other.n && this.clients.get(other.c);
      if (!c || c.px === undefined) return [x, LINK_Y, z];
      const l = Math.hypot(c.px - x, c.pz - z) || 1;
      return [x + ((c.px - x) / l) * REACH, LINK_Y, z + ((c.pz - z) / l) * REACH];
    }
    const c = this.clients.get(e.c);
    return c && c.px !== undefined ? [c.px, 1, c.pz] : null;
  }
  buildMessages(vnow, now) {
    let n = 0;
    // at real-time speed hundreds are in flight: each is drawn fainter and shorter
    const crowd = clamp(130 / (this.parts.length || 1), 0.3, 1);
    const tail = crowd < 0.6 ? 3 : 6;
    for (const p of this.parts) {
      const t = 1 - (p.tA - vnow) / p.dur;
      if (t >= 1) {
        if (!p.to.n) { const c = this.clients.get(p.to.c); if (c) c.flash = now; }
        else if (p.alpha > 0.5) {
          const from = p.from.n && this.nodes.get(p.from.n), to = this.nodes.get(p.to.n);
          const e = from ? this.linkPoint(from, to, 1 - this.trim(from, to), from.id < to.id ? 0.13 : -0.13) : this.endpoint(p.to, p.from);
          if (e) this.fx.push({ splash: true, x: e[0], y: e[1], z: e[2], color: this.rgbOf(p.color), t0: now, dur: 360 });
        }
        continue;
      }
      this.parts[n++] = p;
      if (t <= 0) continue;
      const p0 = this.endpoint(p.from, p.to), p1 = this.endpoint(p.to, p.from);
      if (!p0 || !p1) continue;
      if (!p.started) {
        p.started = true;
        if (p.beat && p.from.n) {
          const nd = this.nodes.get(p.from.n);
          if (now - nd.beatT > 650) { nd.beatT = now; this.ripple(nd.x, nd.z, this.f.dim, 0.3, 1000); }
        }
      }
      const color = this.rgbOf(p.color);
      const a = p.from.n && p.to.n ? this.nodes.get(p.from.n) : null;
      const b = a ? this.nodes.get(p.to.n) : null;
      for (let k = 0; k < tail; k++) {
        const tk = t - k * 0.028;
        if (tk <= 0) break;
        const tt = ease(tk) * 0.65 + tk * 0.35;
        let pos;
        if (a) {
          const lo = a.id < b.id, tr = this.trim(a, b);
          const along = tr + tt * (1 - 2 * tr);
          pos = this.linkPoint(lo ? a : b, lo ? b : a, lo ? along : 1 - along, lo ? 0.13 : -0.13);
        } else {
          pos = [lerp(p0[0], p1[0], tt), lerp(p0[1], p1[1], tt) + Math.sin(tt * Math.PI) * 1.5, lerp(p0[2], p1[2], tt) + Math.sin(tt * Math.PI) * Math.sin(p.wob) * 0.7];
        }
        const size = p.r * 0.07 * (1 - k * 0.11) * (0.55 + 0.45 * crowd);
        if (this.dark) this.sprite(pos[0], pos[1], pos[2], size * 1.4, color, p.alpha * crowd * (1 - k / tail) * (k ? 0.45 : 0.95), 0);
        else if (k < 4) this.sprite(pos[0], pos[1], pos[2], size * (p.vote ? 0.55 : 0.42), color, p.alpha * (0.4 + 0.6 * crowd) * (k ? 0.34 - k * 0.07 : 0.92), 3);
      }
    }
    this.parts.length = n;
  }
  rgbOf(c) { return (this.rgbCache ||= new Map()).get(c) || this.rgbCache.set(c, unit3(c)).get(c); }
  buildFx(now, dt) {
    let n = 0;
    const s = dt / 1000;
    for (const p of this.fx) {
      const t = (now - p.t0) / p.dur;
      if (t >= 1) continue;
      this.fx[n++] = p;
      if (t < 0) continue;
      if (p.splash) { this.sprite(p.x, p.y, p.z, 0.1 + t * (this.dark ? 0.5 : 0.3), p.color, (this.dark ? 0.55 : 0.3) * (1 - t), 2); continue; }
      p.vy -= p.grav * s;
      p.x += p.vx * s; p.y += p.vy * s; p.z += p.vz * s;
      if (p.y < 0.05) { p.y = 0.05; p.vy *= -0.3; p.vx *= 0.7; p.vz *= 0.7; }
      this.sprite(p.x, p.y, p.z, p.size * (p.shape === 0 ? 1.8 : 1), p.color, 1 - t, p.shape, p.rot + t * 5);
    }
    this.fx.length = n;
  }
  // ---------------------------------------------------------------- paint
  paint(now, dt) {
    const gl = this.gl, f = this.f, time = this.reduced ? 0 : now / 1000, dark = this.dark ? 1 : 0;
    this.bloom.begin();
    gl.disable(gl.DEPTH_TEST);
    gl.disable(gl.BLEND);
    gl.disable(gl.CULL_FACE);
    gl.depthMask(true);
    gl.clear(gl.DEPTH_BUFFER_BIT);
    // sky, with a glow where the cluster stands
    const c = this.project(0, this.topH * 0.3, 0);
    let p = this.prog.sky;
    gl.useProgram(p.p);
    gl.uniform3fv(p.u.uTop, f.top);
    gl.uniform3fv(p.u.uBottom, f.bottom);
    gl.uniform3fv(p.u.uGlow, this.dark ? [0.13, 0.125, 0.12] : [1, 1, 1]);
    gl.uniform2f(p.u.uCenter, c[0] / this.w, 1 - c[1] / this.h);
    gl.uniform1f(p.u.uAspect, this.w / this.h);
    gl.uniform1f(p.u.uDark, dark);
    gl.bindVertexArray(this.bloom.empty);
    gl.drawArrays(gl.TRIANGLES, 0, 3);
    const arcs = this.prog.arc;
    const useArcs = (mirror) => {
      gl.useProgram(arcs.p);
      gl.uniformMatrix4fv(arcs.u.uVP, false, this.vp);
      gl.uniform3fv(arcs.u.uEye, this.eye);
      gl.uniform3fv(arcs.u.uAsh, f.ash);
      gl.uniform3fv(arcs.u.uTick, f.floor);
      gl.uniform1f(arcs.u.uTime, time);
      gl.uniform1f(arcs.u.uDark, dark);
      gl.uniform1f(arcs.u.uMirror, mirror);
    };
    gl.enable(gl.BLEND);
    gl.blendFuncSeparate(gl.SRC_ALPHA, gl.ONE_MINUS_SRC_ALPHA, gl.ONE, gl.ONE_MINUS_SRC_ALPHA);
    // the polished floor of the dark studio mirrors the towers
    if (this.dark) {
      gl.enable(gl.DEPTH_TEST);
      useArcs(-1);
      gl.colorMask(false, false, false, false);
      this.solid.draw();
      gl.colorMask(true, true, true, true);
      gl.depthFunc(gl.LEQUAL);
      gl.depthMask(false);
      this.solid.draw();
      gl.depthMask(true);
      gl.depthFunc(gl.LESS);
      gl.clear(gl.DEPTH_BUFFER_BIT);
      gl.disable(gl.DEPTH_TEST);
    }
    // the floor, under everything
    p = this.prog.floor;
    gl.useProgram(p.p);
    gl.uniformMatrix4fv(p.u.uVP, false, this.vp);
    gl.uniform3fv(p.u.uLine, f.floor);
    gl.uniform3fv(p.u.uPool, f.signal);
    gl.uniform1f(p.u.uRc, this.rc || 5);
    gl.uniform1f(p.u.uDark, dark);
    gl.uniform3f(p.u.uLead, this.lead[0], this.lead[1], this.lead[2] * (this.dark ? 0.2 : 0.09));
    const sh = this.shData ||= new Float32Array(24);
    sh.fill(0);
    let k = 0;
    for (const nd of this.nodes.values()) {
      if (k > 5) break;
      const [x, z] = this.ground(nd);
      sh.set([x, z, R_OUT + 1.25, this.dark ? 0.55 : 0.2], k++ * 4);
    }
    gl.uniform4fv(p.u.uSh, sh);
    const rip = this.ripData ||= new Float32Array(32), ripC = this.ripCol ||= new Float32Array(24);
    rip.fill(0);
    this.ripples = this.ripples.filter((r) => now - r.t0 < r.dur);
    this.ripples.forEach((r, i) => {
      rip.set([r.x, r.z, (now - r.t0) / r.dur, r.strength], i * 4);
      ripC.set(r.color, i * 3);
    });
    gl.uniform4fv(p.u.uRip, rip);
    gl.uniform3fv(p.u.uRipC, ripC);
    gl.bindVertexArray(this.floor);
    gl.drawArrays(gl.TRIANGLES, 0, 6);
    // the solid parts
    gl.disable(gl.BLEND);
    gl.enable(gl.DEPTH_TEST);
    useArcs(1);
    this.solid.draw();
    // then everything see-through, which tests depth but does not write it
    gl.depthMask(false);
    gl.enable(gl.BLEND);
    this.glass.draw();
    p = this.prog.rib;
    gl.useProgram(p.p);
    gl.uniformMatrix4fv(p.u.uVP, false, this.vp);
    if (this.strips.length) {
      gl.bindVertexArray(this.rib);
      gl.bindBuffer(gl.ARRAY_BUFFER, this.ribBuf);
      gl.bufferSubData(gl.ARRAY_BUFFER, 0, this.ribData, 0, this.ribN);
      for (const [start, count] of this.strips) gl.drawArrays(gl.TRIANGLE_STRIP, start, count);
    }
    if (this.dark) gl.blendFuncSeparate(gl.SRC_ALPHA, gl.ONE, gl.ONE, gl.ONE);
    p = this.prog.wall;
    gl.useProgram(p.p);
    gl.uniformMatrix4fv(p.u.uVP, false, this.vp);
    gl.uniform3fv(p.u.uEye, this.eye);
    gl.uniform1f(p.u.uTime, time);
    this.walls.draw();
    p = this.prog.sprite;
    gl.useProgram(p.p);
    gl.uniformMatrix4fv(p.u.uVP, false, this.vp);
    gl.uniform3fv(p.u.uRight, this.right);
    gl.uniform3fv(p.u.uUp, this.upv);
    gl.uniform1f(p.u.uDark, dark);
    gl.blendFunc(gl.ONE, gl.ONE_MINUS_SRC_ALPHA);
    this.sprites.draw();
    gl.depthMask(true);
    this.flash = Math.max(0, this.flash - dt / 1400);
    this.lead[2] *= 0.9;
    this.bloom.end({ strength: this.dark ? 0.55 : 0, threshold: this.dark ? 0.84 : 2, vignette: this.dark ? 0.34 : 0.05,
      flash: this.reduced ? 0 : this.flash, flashColor: this.flashColor });
  }

  // ---------------------------------------------------------------- labels
  place(now) {
    const vn = this.now;
    const close = this.tour > 1.5 && this.tour < 4.5;
    const subject = close ? this.pick(this.tour >= 2.5) : null;
    const hero = this.tour < 0.5;
    const eyeAngle = Math.atan2(this.eye[0], this.eye[2]);
    for (const nd of this.nodes.values()) {
      const [x, z] = this.ground(nd);
      const top = this.topOf(nd);
      const centre = this.project(x, 0.9, z);
      const side = this.project(x + this.right[0] * 1.6, 0.9 + this.right[1] * 1.6, z + this.right[2] * 1.6);
      const r = Math.abs(side[0] - centre[0]);
      const head = this.project(x, Math.max(1.7, top) + 0.25, z);
      const foot = this.project(x + Math.sin(eyeAngle) * 1.7, 0, z + Math.cos(eyeAngle) * 1.7);
      nd.box = { x0: centre[0] - r, x1: centre[0] + r, y0: Math.min(head[1], centre[1] - r * 0.6), y1: Math.max(foot[1], centre[1] + r * 0.4), r, depth: centre[2] };
      const role = !nd.up ? "down" : nd.g ? ROLE_LABEL[nd.g.role] || nd.g.role : "starting";
      const sub = nd.up && nd.g ? `term ${nd.g.term}, log ${nd.g.log_end}, hw ${nd.g.high_watermark}` : !nd.up ? nd.downMode || "plug pulled" : "booting";
      const st = nd.st;
      let badge = "";
      if (st && st.up && st.clock_stalled_until_ms > vn) badge += `<em class="b-clock">clock stopped ${Math.ceil(st.clock_stalled_until_ms - vn)} ms</em>`;
      if (st && st.up && st.slow_disk_until_ms > vn) badge += `<em class="b-disk">disk busy ${Math.ceil(st.slow_disk_until_ms - vn)} ms</em>`;
      const pips = (nd.groups || []).map((g) => {
        const flash = nd.badgeT && now - (nd.badgeT[g.name] || -1e9) < 800;
        return `<i class="${g.role === "leader" ? "l" : /candidate/.test(g.role) ? "c" : ""}${g.name === this.focus ? " f" : ""}${flash ? " x" : ""}"></i>`;
      }).join("");
      const tone = !nd.up || /candidate/.test(role) ? "bad" : role === "leader" ? "lead" : "";
      const part = nd.parts ||= (() => {
        nd.el.innerHTML = `<span class="nl-pips"></span><b>Node ${nd.id}</b><span class="r"></span><small></small><span class="nl-badges"></span>`;
        const [p, , r, s, b] = nd.el.children;
        return { p, r, s, b, was: {} };
      })();
      const write = (key, value, apply) => { if (part.was[key] !== value) { part.was[key] = value; apply(value); } };
      write("pips", pips, (v) => { part.p.innerHTML = v; });
      write("role", role, (v) => { part.r.textContent = v; });
      write("tone", tone, (v) => { part.r.className = "r " + v; });
      write("sub", sub, (v) => { part.s.textContent = v; });
      write("badge", badge, (v) => { part.b.innerHTML = v; });
      nd.el.style.transform = `translate(${foot[0].toFixed(1)}px, ${(foot[1] + 4).toFixed(1)}px) translateX(-50%)`;
      nd.el.classList.toggle("lead", role === "leader");
      nd.el.classList.toggle("down", !nd.up);
      nd.el.style.opacity = close && nd !== subject ? 0 : 1;
      if (nd.stamp) {
        const s = this.project(x, top + 1.1, z);
        nd.stamp.style.transform = `translate(${s[0].toFixed(1)}px, ${s[1].toFixed(1)}px)`;
      }
    }
    const letter = { admin: "A", producer: "P", fetcher: "F", committer: "C", hunter: "H", reader: "R" };
    for (const c of this.clients.values()) {
      if (!c.el || c.px === undefined) continue;
      const kind = this.clientKinds[c.id] || "";
      if (c.kind !== kind) { c.kind = kind; c.el.textContent = letter[kind] || ""; }
      const s = this.project(c.px, 1, c.pz);
      c.el.style.transform = `translate(${s[0].toFixed(1)}px, ${s[1].toFixed(1)}px)`;
      let hidden = false;
      for (const nd of this.nodes.values()) {
        const b = nd.box;
        if (b && s[2] > b.depth && s[0] > b.x0 && s[0] < b.x1 && s[1] > b.y0 && s[1] < b.y1) hidden = true;
      }
      c.el.style.opacity = hidden || close || hero ? 0 : 1;
    }
    this.placeMarks();
    this.placeHint();
    this.updateHits();
  }
  placeMarks() {
    const pool = this.markPool ||= [];
    const want = this.xmarks || [];
    while (pool.length < want.length) {
      const m = document.createElement("div");
      m.className = "xmark";
      m.textContent = "✕";
      pool.push(m);
    }
    pool.forEach((m, i) => {
      if (i >= want.length) { m.remove(); return; }
      if (!m.isConnected) this.labels.appendChild(m);
      const s = this.project(...want[i]);
      m.style.transform = `translate(${s[0].toFixed(1)}px, ${s[1].toFixed(1)}px)`;
    });
  }
  // the first time round, the leader's plug says what it is for
  placeHint() {
    const lead = [...this.nodes.values()].find((n) => n.up && n.crown > 0.5);
    const show = lead && lead.plugAt && this.w >= 620 && this.tour > 0.85 && this.tour < 1.15 && this.hintUntil && performance.now() < this.hintUntil && !this.drag;
    if (!show) { this.hint?.remove(); return; }
    if (!this.hint) {
      this.hint = document.createElement("div");
      this.hint.className = "plughint";
      this.hint.innerHTML = "<span>Drag to pull the plug</span>";
    }
    if (!this.hint.isConnected) this.labels.appendChild(this.hint);
    this.hint.style.transform = `translate(${lead.plugAt[0].toFixed(1)}px, ${lead.plugAt[1].toFixed(1)}px)`;
  }
}
