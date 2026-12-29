// Runs before anything else: applies the saved theme and draws the loader, the
// logo putting itself together as the simulator downloads: the ring first, then
// the log's entries from the bottom up, the newest last.
(function () {
  try {
    var t = localStorage.getItem("ringlog-theme");
    if (t === "light" || t === "dark") document.documentElement.setAttribute("data-theme", t);
  } catch (e) { /* storage may be unavailable; the system theme applies */ }

  var svg = document.getElementById("loadrings");
  if (!svg) return;
  var NS = "http://www.w3.org/2000/svg";
  function path(d, fill, opacity) {
    var e = document.createElementNS(NS, "path");
    e.setAttribute("d", d);
    e.setAttribute("fill", fill);
    if (opacity) e.setAttribute("opacity", opacity);
    svg.appendChild(e);
    return e;
  }
  var RING = "M30 2.07A30 30 0 0 0 30 61.93V44.85A13 13 0 0 1 30 19.15Z";
  var BARS = ["M34 44.67H59.19A30 30 0 0 1 34 61.93Z", "M34 23.33H60.72A30 30 0 0 1 60.72 40.67H34Z", "M34 2.07A30 30 0 0 1 59.19 19.33H34Z"];
  path(RING + BARS.join(""), "var(--ink)", "0.12");
  var ring = path(RING, "var(--ink)");
  var bars = BARS.map(function (d, i) {
    var b = path(d, i === 2 ? "var(--signal)" : "var(--ink)");
    b.setAttribute("class", "bar");
    return b;
  });
  window.__loader = {
    set: function (f) {
      var part = function (from, to) { return Math.max(0, Math.min(1, (f - from) / (to - from))); };
      ring.style.opacity = part(0, 0.35);
      bars[0].style.transform = "scaleX(" + part(0.3, 0.55) + ")";
      bars[1].style.transform = "scaleX(" + part(0.55, 0.8) + ")";
      bars[2].style.transform = "scaleX(" + part(0.85, 1) + ")";
    },
  };
  window.__loader.set(0.06);
})();
