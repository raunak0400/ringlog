// A small WebGL2 toolkit for the 3D stage: matrices, shaders, the few meshes the
// towers are built from, and the bloom that makes lit rings glow. No library.

// ---------------------------------------------------------------- math
export function perspective(out, fovy, aspect, near, far) {
  const f = 1 / Math.tan(fovy / 2);
  out.fill(0);
  out[0] = f / aspect; out[5] = f;
  out[10] = (far + near) / (near - far); out[11] = -1;
  out[14] = (2 * far * near) / (near - far);
  return out;
}
export function lookAt(out, eye, target, right, up) {
  let zx = eye[0] - target[0], zy = eye[1] - target[1], zz = eye[2] - target[2];
  let l = Math.hypot(zx, zy, zz) || 1; zx /= l; zy /= l; zz /= l;
  let xx = zz, xy = 0, xz = -zx; // world up (0,1,0) x z
  l = Math.hypot(xx, xy, xz) || 1; xx /= l; xz /= l;
  const yx = zy * xz - zz * xy, yy = zz * xx - zx * xz, yz = zx * xy - zy * xx;
  out[0] = xx; out[1] = yx; out[2] = zx; out[3] = 0;
  out[4] = xy; out[5] = yy; out[6] = zy; out[7] = 0;
  out[8] = xz; out[9] = yz; out[10] = zz; out[11] = 0;
  out[12] = -(xx * eye[0] + xy * eye[1] + xz * eye[2]);
  out[13] = -(yx * eye[0] + yy * eye[1] + yz * eye[2]);
  out[14] = -(zx * eye[0] + zy * eye[1] + zz * eye[2]);
  out[15] = 1;
  if (right) { right[0] = xx; right[1] = xy; right[2] = xz; }
  if (up) { up[0] = yx; up[1] = yy; up[2] = yz; }
  return out;
}
export function multiply(out, a, b) {
  for (let c = 0; c < 4; c++) {
    const b0 = b[c * 4], b1 = b[c * 4 + 1], b2 = b[c * 4 + 2], b3 = b[c * 4 + 3];
    out[c * 4] = a[0] * b0 + a[4] * b1 + a[8] * b2 + a[12] * b3;
    out[c * 4 + 1] = a[1] * b0 + a[5] * b1 + a[9] * b2 + a[13] * b3;
    out[c * 4 + 2] = a[2] * b0 + a[6] * b1 + a[10] * b2 + a[14] * b3;
    out[c * 4 + 3] = a[3] * b0 + a[7] * b1 + a[11] * b2 + a[15] * b3;
  }
  return out;
}

// ---------------------------------------------------------------- programs
export function program(gl, vs, fs) {
  const make = (type, src) => {
    const s = gl.createShader(type);
    gl.shaderSource(s, "#version 300 es\nprecision highp float;\n" + src);
    gl.compileShader(s);
    if (!gl.getShaderParameter(s, gl.COMPILE_STATUS) && !gl.isContextLost()) throw new Error("shader: " + gl.getShaderInfoLog(s));
    return s;
  };
  const p = gl.createProgram();
  gl.attachShader(p, make(gl.VERTEX_SHADER, vs));
  gl.attachShader(p, make(gl.FRAGMENT_SHADER, fs));
  gl.linkProgram(p);
  if (!gl.getProgramParameter(p, gl.LINK_STATUS) && !gl.isContextLost()) throw new Error("link: " + gl.getProgramInfoLog(p));
  const u = {};
  const n = gl.getProgramParameter(p, gl.ACTIVE_UNIFORMS) || 0;
  for (let i = 0; i < n; i++) {
    const name = gl.getActiveUniform(p, i).name.replace(/\[0\]$/, "");
    u[name] = gl.getUniformLocation(p, name);
  }
  return { p, u };
}

// A vertex array of a static mesh (location 0) plus per-instance vec4s (1, 2, …),
// with a buffer that is refilled each frame.
export class Instanced {
  constructor(gl, mesh, meshSize, vecs, capacity) {
    this.gl = gl;
    this.count = mesh.length / meshSize;
    this.stride = vecs * 4;
    this.data = new Float32Array(capacity * this.stride);
    this.n = 0;
    this.capacity = capacity;
    this.vao = gl.createVertexArray();
    gl.bindVertexArray(this.vao);
    const mb = gl.createBuffer();
    gl.bindBuffer(gl.ARRAY_BUFFER, mb);
    gl.bufferData(gl.ARRAY_BUFFER, mesh, gl.STATIC_DRAW);
    gl.enableVertexAttribArray(0);
    gl.vertexAttribPointer(0, meshSize, gl.FLOAT, false, 0, 0);
    this.buf = gl.createBuffer();
    gl.bindBuffer(gl.ARRAY_BUFFER, this.buf);
    gl.bufferData(gl.ARRAY_BUFFER, this.data.byteLength, gl.DYNAMIC_DRAW);
    for (let i = 0; i < vecs; i++) {
      gl.enableVertexAttribArray(1 + i);
      gl.vertexAttribPointer(1 + i, 4, gl.FLOAT, false, this.stride * 4, i * 16);
      gl.vertexAttribDivisor(1 + i, 1);
    }
    gl.bindVertexArray(null);
  }
  reset() { this.n = 0; }
  // returns the offset to write this instance at, or -1 when full
  next() {
    if (this.n >= this.capacity) return -1;
    return this.n++ * this.stride;
  }
  draw() {
    if (!this.n) return;
    const gl = this.gl;
    gl.bindVertexArray(this.vao);
    gl.bindBuffer(gl.ARRAY_BUFFER, this.buf);
    gl.bufferSubData(gl.ARRAY_BUFFER, 0, this.data, 0, this.n * this.stride);
    gl.drawArraysInstanced(gl.TRIANGLES, 0, this.count, this.n);
    gl.bindVertexArray(null);
  }
}

// ---------------------------------------------------------------- meshes
// A washer segment with chamfered outer edges, as (along the arc 0..1, profile
// point, face). Profile points, in the (radius, height) plane: 0 inner bottom,
// 1 outer bottom before the chamfer, 2 above it, 3 outer top below the chamfer,
// 4 top after it, 5 inner top. Faces: 0 top, 1 upper chamfer, 2 outer,
// 3 lower chamfer, 4 bottom, 5 inner, 6 start cap, 7 end cap.
export function washerMesh(segments = 48) {
  const v = [];
  const faces = [[5, 4, 0], [4, 3, 1], [3, 2, 2], [2, 1, 3], [1, 0, 4], [0, 5, 5]];
  for (let i = 0; i < segments; i++) {
    const u0 = i / segments, u1 = (i + 1) / segments;
    for (const [p, q, f] of faces) v.push(u0, p, f, u1, p, f, u1, q, f, u0, p, f, u1, q, f, u0, q, f);
  }
  for (const [u, f] of [[0, 6], [1, 7]]) for (const [b1, c1] of [[1, 2], [2, 3], [3, 4], [4, 5]]) v.push(u, 0, f, u, b1, f, u, c1, f);
  return new Float32Array(v);
}
// An open cylinder wall, as (around 0..1, up 0..1).
export function wallMesh(segments = 48, rows = 1) {
  const v = [];
  for (let i = 0; i < segments; i++) for (let j = 0; j < rows; j++) {
    const u0 = i / segments, u1 = (i + 1) / segments, h0 = j / rows, h1 = (j + 1) / rows;
    v.push(u0, h0, u1, h0, u1, h1, u0, h0, u1, h1, u0, h1);
  }
  return new Float32Array(v);
}
export const quadMesh = () => new Float32Array([-1, -1, 1, -1, 1, 1, -1, -1, 1, 1, -1, 1]);

// ---------------------------------------------------------------- post
const FULL_VS = `out vec2 vUv; void main(){ vec2 p = vec2((gl_VertexID<<1)&2, gl_VertexID&2); vUv = p; gl_Position = vec4(p*2.0-1.0, 0.0, 1.0); }`;
export const fullscreenVS = FULL_VS;

// The scene is drawn into a multisampled float target, resolved, and its bright
// parts blurred at three sizes and added back.
export class Bloom {
  constructor(gl) {
    this.gl = gl;
    this.float = !!gl.getExtension("EXT_color_buffer_float");
    this.samples = Math.min(4, gl.getParameter(gl.MAX_SAMPLES) || 0);
    this.bright = program(gl, FULL_VS, `uniform sampler2D uTex; uniform vec2 uPx; uniform float uThresh; in vec2 vUv; out vec4 o;
      void main(){ vec3 c = vec3(0.0);
        c += texture(uTex, vUv + uPx*vec2(-1,-1)).rgb; c += texture(uTex, vUv + uPx*vec2(1,-1)).rgb;
        c += texture(uTex, vUv + uPx*vec2(-1,1)).rgb; c += texture(uTex, vUv + uPx*vec2(1,1)).rgb; c *= 0.25;
        // saturated light glows; pale surfaces need to be much brighter to
        float hi = max(c.r, max(c.g, c.b)), lo = min(c.r, min(c.g, c.b));
        float l = mix(dot(c, vec3(0.299, 0.587, 0.114)), hi, hi > 0.0 ? (hi - lo) / hi : 0.0); o = vec4(c * smoothstep(uThresh, uThresh + 0.2, l), 1.0); }`);
    this.blur = program(gl, FULL_VS, `uniform sampler2D uTex; uniform vec2 uDir; in vec2 vUv; out vec4 o;
      void main(){ vec3 c = texture(uTex, vUv).rgb * 0.227027;
        vec2 a = uDir * 1.3846154, b = uDir * 3.2307692;
        c += (texture(uTex, vUv + a).rgb + texture(uTex, vUv - a).rgb) * 0.3162162;
        c += (texture(uTex, vUv + b).rgb + texture(uTex, vUv - b).rgb) * 0.0702703;
        o = vec4(c, 1.0); }`);
    this.final = program(gl, FULL_VS, `uniform sampler2D uTex, uB1, uB2; uniform float uStrength, uVignette, uFlash; uniform vec3 uFlashColor; in vec2 vUv; out vec4 o;
      void main(){ vec3 c = texture(uTex, vUv).rgb;
        c += (texture(uB1, vUv).rgb * 1.05 + texture(uB2, vUv).rgb * 1.1) * uStrength;
        vec2 d = vUv - 0.5; float edge = smoothstep(0.2, 0.85, dot(d, d) * 1.7);
        c *= 1.0 - edge * uVignette;
        c += uFlashColor * uFlash * (0.25 + edge);
        c += (fract(sin(dot(gl_FragCoord.xy, vec2(12.9898, 78.233))) * 43758.5453) - 0.5) / 255.0;
        o = vec4(c, 1.0); }`);
    this.empty = gl.createVertexArray();
    this.targets = [];
  }

  target(w, h) {
    const gl = this.gl;
    const tex = gl.createTexture();
    gl.bindTexture(gl.TEXTURE_2D, tex);
    if (this.float) gl.texImage2D(gl.TEXTURE_2D, 0, gl.R11F_G11F_B10F, w, h, 0, gl.RGB, gl.UNSIGNED_INT_10F_11F_11F_REV, null);
    else gl.texImage2D(gl.TEXTURE_2D, 0, gl.RGBA8, w, h, 0, gl.RGBA, gl.UNSIGNED_BYTE, null);
    for (const [k, v] of [[gl.TEXTURE_MIN_FILTER, gl.LINEAR], [gl.TEXTURE_MAG_FILTER, gl.LINEAR], [gl.TEXTURE_WRAP_S, gl.CLAMP_TO_EDGE], [gl.TEXTURE_WRAP_T, gl.CLAMP_TO_EDGE]]) gl.texParameteri(gl.TEXTURE_2D, k, v);
    const fbo = gl.createFramebuffer();
    gl.bindFramebuffer(gl.FRAMEBUFFER, fbo);
    gl.framebufferTexture2D(gl.FRAMEBUFFER, gl.COLOR_ATTACHMENT0, gl.TEXTURE_2D, tex, 0);
    const t = { tex, fbo, w, h };
    this.targets.push(t);
    return t;
  }

  resize(w, h, wanted) {
    const gl = this.gl;
    for (const t of this.targets) { gl.deleteFramebuffer(t.fbo); gl.deleteTexture(t.tex); }
    this.targets = [];
    if (this.msaaFbo) { gl.deleteFramebuffer(this.msaaFbo); gl.deleteRenderbuffer(this.msaaColor); gl.deleteRenderbuffer(this.depth); }
    const samples = Math.min(wanted, this.samples);
    const format = this.float ? gl.R11F_G11F_B10F : gl.RGBA8;
    this.w = w; this.h = h;
    this.scene = this.target(w, h);
    this.levels = [4, 8].map((d) => {
      const lw = Math.max(1, w / d | 0), lh = Math.max(1, h / d | 0);
      return { a: this.target(lw, lh), b: this.target(lw, lh) };
    });
    this.msaaFbo = gl.createFramebuffer();
    gl.bindFramebuffer(gl.FRAMEBUFFER, this.msaaFbo);
    this.msaaColor = gl.createRenderbuffer();
    gl.bindRenderbuffer(gl.RENDERBUFFER, this.msaaColor);
    gl.renderbufferStorageMultisample(gl.RENDERBUFFER, samples, format, w, h);
    gl.framebufferRenderbuffer(gl.FRAMEBUFFER, gl.COLOR_ATTACHMENT0, gl.RENDERBUFFER, this.msaaColor);
    this.depth = gl.createRenderbuffer();
    gl.bindRenderbuffer(gl.RENDERBUFFER, this.depth);
    gl.renderbufferStorageMultisample(gl.RENDERBUFFER, samples, gl.DEPTH_COMPONENT24, w, h);
    gl.framebufferRenderbuffer(gl.FRAMEBUFFER, gl.DEPTH_ATTACHMENT, gl.RENDERBUFFER, this.depth);
  }

  begin() {
    const gl = this.gl;
    gl.bindFramebuffer(gl.FRAMEBUFFER, this.msaaFbo);
    gl.viewport(0, 0, this.w, this.h);
  }

  end({ strength, threshold, vignette, flash, flashColor }) {
    const gl = this.gl;
    gl.bindFramebuffer(gl.READ_FRAMEBUFFER, this.msaaFbo);
    gl.bindFramebuffer(gl.DRAW_FRAMEBUFFER, this.scene.fbo);
    gl.blitFramebuffer(0, 0, this.w, this.h, 0, 0, this.w, this.h, gl.COLOR_BUFFER_BIT, gl.NEAREST);
    gl.disable(gl.DEPTH_TEST);
    gl.disable(gl.BLEND);
    gl.bindVertexArray(this.empty);
    const pass = (prog, src, dst) => {
      gl.bindFramebuffer(gl.FRAMEBUFFER, dst ? dst.fbo : null);
      gl.viewport(0, 0, dst ? dst.w : this.w, dst ? dst.h : this.h);
      gl.activeTexture(gl.TEXTURE0);
      gl.bindTexture(gl.TEXTURE_2D, src.tex);
      gl.uniform1i(prog.u.uTex, 0);
      gl.drawArrays(gl.TRIANGLES, 0, 3);
    };
    let src = this.scene;
    if (strength > 0) this.levels.forEach((lv, i) => {
      if (i === 0) {
        gl.useProgram(this.bright.p);
        gl.uniform2f(this.bright.u.uPx, 1 / src.w, 1 / src.h);
        gl.uniform1f(this.bright.u.uThresh, threshold);
        pass(this.bright, src, lv.a);
      } else {
        gl.useProgram(this.blur.p);
        gl.uniform2f(this.blur.u.uDir, 0, 0);
        pass(this.blur, src, lv.a);
      }
      gl.useProgram(this.blur.p);
      gl.uniform2f(this.blur.u.uDir, 1 / lv.a.w, 0);
      pass(this.blur, lv.a, lv.b);
      gl.uniform2f(this.blur.u.uDir, 0, 1 / lv.a.h);
      pass(this.blur, lv.b, lv.a);
      src = lv.a;
    });
    gl.useProgram(this.final.p);
    this.levels.forEach((lv, i) => {
      gl.activeTexture(gl.TEXTURE1 + i);
      gl.bindTexture(gl.TEXTURE_2D, lv.a.tex);
      gl.uniform1i(this.final.u["uB" + (i + 1)], 1 + i);
    });
    gl.uniform1f(this.final.u.uStrength, strength);
    gl.uniform1f(this.final.u.uVignette, vignette);
    gl.uniform1f(this.final.u.uFlash, flash);
    gl.uniform3fv(this.final.u.uFlashColor, flashColor);
    pass(this.final, this.scene, null);
    gl.bindVertexArray(null);
  }
}
