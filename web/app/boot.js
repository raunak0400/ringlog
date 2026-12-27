// Runs before anything else: applies the saved theme and draws the loader, a
// dial whose ticks light and whose core grows as the simulator downloads.
(function () {
  try {
    var t = localStorage.getItem("ringlog-theme");
    if (t === "light" || t === "dark") document.documentElement.setAttribute("data-theme", t);
  } catch (e) { /* storage may be unavailable; the system theme applies */ }

  var svg = document.getElementById("loadrings");
  if (!svg) return;
  var NS = "http://www.w3.org/2000/svg";
  var N = 60;
  function el(name, attrs) {
    var e = document.createElementNS(NS, name);
    for (var k in attrs) e.setAttribute(k, attrs[k]);
    svg.appendChild(e);
    return e;
  }
  el("circle", { cx: 120, cy: 120, r: 112, fill: "var(--bark)" });
  [26, 52, 78].forEach(function (r) {
    el("circle", { cx: 120, cy: 120, r: r, fill: "none", stroke: "var(--mud)", "stroke-opacity": ".35" });
  });
  var ticks = [];
  for (var i = 0; i < N; i++) {
    var a = (i / N) * Math.PI * 2 - Math.PI / 2;
    var inner = i % 5 === 0 ? 92 : 97;
    ticks.push(el("line", {
      x1: 120 + Math.cos(a) * inner, y1: 120 + Math.sin(a) * inner,
      x2: 120 + Math.cos(a) * 106, y2: 120 + Math.sin(a) * 106,
      stroke: "var(--mud)", "stroke-width": i % 5 === 0 ? 2.4 : 1.6, "stroke-opacity": ".45",
    }));
  }
  var core = el("circle", { cx: 120, cy: 120, r: 0, fill: "var(--heart)" });
  core.style.transition = "r .5s ease";
  el("circle", { cx: 120, cy: 120, r: 4, fill: "var(--bark)" });
  window.__loader = {
    set: function (f) {
      f = Math.max(0, Math.min(1, f));
      var n = Math.round(f * N);
      for (var i = 0; i < N; i++) {
        ticks[i].setAttribute("stroke", i < n ? "var(--sap)" : "var(--mud)");
        ticks[i].setAttribute("stroke-opacity", i < n ? "1" : ".45");
      }
      core.setAttribute("r", (78 * Math.sqrt(f)).toFixed(1));
    },
  };
  window.__loader.set(0.06);
})();
