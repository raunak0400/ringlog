// The evidence below the stage: the checker's invariants, how often the campaign
// caught each planted bug, the client matrix and the headline figures. Every
// number and status here comes from facts.json, which web/tools/facts.mjs reads
// from reports/*.json.
import { INVARIANTS } from "./verdict.js";
import { SCENARIOS } from "./scenarios.js";

const esc = (s) => String(s).replace(/[&<>"]/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" }[c]));
const fmt = (n) => Number(n).toLocaleString("en");

// docs/BUILD_NOTES.md: why the three rarest are rare
const NOTES = {
  "commit-old-term": "Never caught. In this design a leader's marker always travels in the same message as the entries it protects, so the removed rule is never the deciding one.",
  "no-term-check": "Caught rarely. A leader that cannot reach a quorum steps down within two election timeouts, so a stale one seldom lasts long enough to be believed.",
  "no-read-barrier": "Caught only where clocks stall. With healthy clocks a deposed coordinator steps down before anything newer can be acknowledged.",
};

// Sorted bars from a shared baseline: how often each is caught compares at a glance.
function renderPlants(el, plants) {
  const share = (p) => p.caught / p.seeds;
  const names = Object.keys(plants).sort((a, b) => share(plants[b]) - share(plants[a]));
  el.innerHTML = names.map((name) => {
    const p = plants[name], f = share(p);
    const scenario = SCENARIOS.find((s) => s.plant === name);
    const action = scenario
      ? `<button class="sbtn" type="button" data-play="${esc(scenario.id)}">Play the scenario</button>`
      : `<button class="sbtn" type="button" data-plant="${esc(name)}">Plant it and run</button>`;
    const pct = f === 0 ? "0%" : `${(f * 100).toFixed(f < 0.1 ? 1 : 0)}%`;
    return `<li class="plant${p.caught ? "" : " never"}">
      <div><h4>${esc(name)}</h4><p data-what="${esc(name)}"></p>${NOTES[name] ? `<p class="note">${NOTES[name]}</p>` : ""}</div>
      <div class="meter">
        <div class="top-line"><span class="pct">${pct}</span><span class="count">caught in <b>${fmt(p.caught)}</b> of ${fmt(p.seeds)} runs${p.invariants.length ? `, by invariant${p.invariants.length > 1 ? "s" : ""} ${p.invariants.join(", ")}` : ""}</span></div>
        <div class="bar" aria-hidden="true"><i style="--w:${(f * 100).toFixed(2)}%"></i></div>
      </div>
      ${action}</li>`;
  }).join("");
}

export function describePlants(list) {
  for (const p of list) {
    const el = document.querySelector(`[data-what="${p.name}"]`);
    if (el) el.textContent = p.what.charAt(0).toUpperCase() + p.what.slice(1) + ".";
  }
}

function renderInvariants(el) {
  el.innerHTML = Object.entries(INVARIANTS).map(([n, [name, what]]) =>
    `<li><span class="num">${n}</span><div><h4>${esc(name)}</h4><p>${esc(what)}</p></div></li>`).join("");
}

const STATUS = {
  passed: ["pass", "passed"],
  passed_kafka_leg_proven_in_linux_ci: ["pass ci", "passed, the Apache Kafka side proven in Linux CI"],
  not_applicable: ["na", "not applicable"],
};

function renderMatrix(el, m, f) {
  if (!m) return;
  const head = `<tr><td></td>${m.operations.map((o) => `<th scope="col"><span>${esc(o)}</span></th>`).join("")}</tr>`;
  const rows = m.clients.map((c) => `<tr><th scope="row">${esc(c)}</th>${m.cells[c].map((s, i) => {
    const [cls, label] = STATUS[s] || ["fail", s];
    return `<td><i class="${cls}" title="${esc(c)}, ${esc(m.operations[i])}: ${esc(label)}"></i><span class="sr">${esc(label)}</span></td>`;
  }).join("")}</tr>`).join("");
  el.innerHTML = `<div class="mscroll" tabindex="0" role="region" aria-label="Client matrix, scrolls sideways"><table><thead>${head}</thead><tbody>${rows}</tbody></table></div>
    <p class="mkey"><span><i class="pass"></i>passed, against Ringlog and against Apache Kafka</span><span><i class="na"></i>not applicable to that client</span>
    <span class="src">${fmt(f.matrix_passed.value)} of ${fmt(f.matrix_total.value)} cells, ${fmt(f.matrix_failed.value)} failed. ${esc(m.source)}</span></p>`;
}

function renderFigures(el, f) {
  const card = (val, what, src, lead) => `<div class="fact${lead ? " lead" : ""}"><b>${val}</b><span>${what}</span><small>${esc(src)}</small></div>`;
  el.innerHTML = [
    card(fmt(f.sim_violations.value), `invariant violations across ${fmt(f.sim_seeds.value)} seeded cluster runs, and ${fmt(f.sim_not_converged.value)} that did not converge after healing`, `${f.sim_violations.source}; ${f.sim_seeds.source}; ${f.sim_not_converged.source}`, true),
    card(fmt(f.sim_faults.value), `faults injected over ${fmt(f.sim_profiles.value)} cluster profiles`, f.sim_faults.source),
    card(fmt(f.sim_operations.value), "client operations completed under those faults", f.sim_operations.source),
    card(`${fmt(f.matrix_passed.value)} of ${fmt(f.matrix_total.value)}`, `client-matrix cells passed by ${fmt(f.matrix_clients.value)} unmodified Kafka clients and tools; ${fmt(f.matrix_failed.value)} failed, ${fmt(f.matrix_not_applicable.value)} not applicable`, `${f.matrix_passed.source}; ${f.matrix_clients.source}`),
    card(`${fmt(f.determinism_differing.value)} of ${fmt(f.determinism_pairs.value)}`, "(profile, seed) pairs whose two runs differed: same seed, same hash, same disk bytes", f.determinism_differing.source),
    card(`${fmt(f.wasm_runs_same.value)} of ${fmt(f.wasm_runs.value)}`, "scripted runs where this WebAssembly build gave the same result for every call as the native build", f.wasm_runs_same.source),
    card(`${(f.wasm_gzip_bytes.value / 1e6).toFixed(1)} MB`, `the simulator, gzipped (${(f.wasm_bytes.value / 1e6).toFixed(1)} MB unpacked): most of it the generated Kafka codec`, f.wasm_gzip_bytes.source),
  ].join("");
}

export function renderProof(data) {
  renderInvariants(document.getElementById("invariants"));
  if (!data || !data.facts) return;
  renderPlants(document.getElementById("plants"), data.plants);
  renderMatrix(document.getElementById("matrix"), data.matrix, data.facts);
  renderFigures(document.getElementById("facts"), data.facts);
  if (data.matrix) {
    document.getElementById("nClients").textContent = fmt(data.matrix.clients.length);
    document.getElementById("nOps").textContent = fmt(data.matrix.operations.length);
  }
}
