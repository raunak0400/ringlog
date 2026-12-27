// Entrance and feedback motion, done with Motion (bundled in motion.js). Only
// opacity and transform move, and nothing moves for people who ask it not to.
import { animate, inView, stagger } from "./motion.js";

const still = matchMedia("(prefers-reduced-motion: reduce)");
const ease = [0.22, 1, 0.36, 1];
const rise = (px) => ({ opacity: [0, 1], transform: [`translateY(${px}px)`, "translateY(0px)"] });

// The one orchestrated moment: the four scenarios arrive in turn.
export function arrive() {
  if (still.matches) return;
  animate(".scn", rise(10), { duration: 0.5, delay: stagger(0.07), ease });
}

// Each result figure settles as it first scrolls into view.
export function revealFacts() {
  if (still.matches) return;
  inView(".fact", (row) => { animate(row, rise(16), { duration: 0.5, ease }); }, { amount: 0.5 });
}

// The verdict lands in answer to "Finish and judge".
export function landVerdict(card) {
  if (still.matches || !card) return;
  animate(card, { opacity: [0, 1], transform: ["translateY(22px) scale(.97)", "translateY(0px) scale(1)"] }, { duration: 0.45, ease: [0.2, 1.25, 0.4, 1] });
}
