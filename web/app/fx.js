// Entrance and feedback motion, done with Motion (bundled in motion.js). Only
// opacity and transform move, and nothing moves for people who ask it not to.
import { animate, inView, stagger } from "./motion.js";

const still = matchMedia("(prefers-reduced-motion: reduce)");
const ease = [0.22, 1, 0.36, 1];
const rise = (px) => ({ opacity: [0, 1], transform: [`translateY(${px}px)`, "translateY(0px)"] });

// The one orchestrated moment: the headline lines up while the towers build.
export function arrive() {
  if (still.matches) return;
  animate(".hero .ln", { opacity: [0, 1], transform: ["translateY(105%)", "translateY(0%)"] }, { duration: 1, delay: stagger(0.1), ease });
  animate(".hero-side p, .actions", rise(18), { duration: 0.8, delay: stagger(0.08, { startDelay: 0.4 }), ease });
  animate(".telemetry div", rise(14), { duration: 0.6, delay: stagger(0.05, { startDelay: 0.7 }), ease });
}

// Evidence settles as it first scrolls into view; the gauges light tick by tick.
export function revealFacts() {
  document.querySelectorAll(".plant, .matrix").forEach((el) => inView(el, () => { el.classList.add("seen"); }, { amount: 0.3 }));
  if (still.matches) return;
  document.querySelectorAll(".fact, .inv-list li").forEach((row) => inView(row, () => { animate(row, rise(18), { duration: 0.6, ease }); }, { amount: 0.4 }));
}

// The verdict lands in answer to "Finish and judge".
export function landVerdict(card) {
  if (still.matches || !card) return;
  animate(card, { opacity: [0, 1], transform: ["translateY(34px) scale(.95)", "translateY(0px) scale(1)"] }, { duration: 0.55, ease: [0.2, 1.25, 0.4, 1] });
}
