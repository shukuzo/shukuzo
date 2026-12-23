// The scene controller. Every drawing with motion carries `data-scene` on its
// root. A scene's CSS animations run only while a quarter of it is on screen
// (`.is-live`, see base.css). Nothing restarts a scene: not a pointer, a
// click, a tap, focus, a resize, the theme or scrolling back to it.
//
// A scene with `data-loop="<ms>"` is a loop, its motion the information. It
// runs while it is in view and pauses out of view; on return it goes on from
// where it was. Every period of running it starts its animations again from
// their first frame, the cycle its own keyframes join.
//
// A scene with `data-rest` tells a story once per page load, the first time
// it comes into view, and stops on its rest frame: the time `data-rest` names
// in ms, or, left empty, the moment its last animation ends. There it stays
// for good, every animation held, except a character's blink (an animation
// named `…blink…`) and a poke (`feel-…`), which go on. A story that leaves
// before it ends, or that is above the screen before it has begun (a reload
// part way down, a link to a section), goes straight to its rest frame.
//
// Any other scene runs its animations while in view and pauses out of view.
//
// A drawing that shows another of its compositions when its box changes size
// starts that composition's animations afresh; a loop puts them at its own
// time in the cycle and a story at its rest frame, before they are painted.
//
// `?t=<ms>` in the URL freezes every animation at that time once the fonts
// have loaded; `window.seek(ms)` does the same from the console. A drawing
// that arrives later (src/scripts/drawings.ts) joins through adopt().

declare global {
  interface Window {
    seek(ms: number): void;
  }
}

const reduced = matchMedia('(prefers-reduced-motion: reduce)').matches;
const scenes: Element[] = [];
const period = (scene: Element) => Number((scene as HTMLElement).dataset.loop);
const tells = (scene: Element) => (scene as HTMLElement).dataset.rest !== undefined;

const kept = (a: Animation) => {
  const name = a instanceof CSSAnimation ? a.animationName : '';
  return name.includes('blink') || name.startsWith('feel-');
};
const story = (scene: Element) => scene.getAnimations({ subtree: true }).filter((a) => !kept(a));

// ---- Loops ------------------------------------------------------------------

// A loop's clock: an empty animation that runs and pauses with the scene, so
// its time is the scene's own time in view.
const clocks = new Map<Element, Animation>();
const cycles = new Map<Element, number>();

function cycle(scene: Element) {
  const clock = clocks.get(scene)!;
  const at = Number(clock.currentTime) % period(scene);
  // play() rewinds an animation that has finished, so the time is set after.
  for (const animation of story(scene)) {
    animation.play();
    animation.currentTime = at;
  }
  cycles.set(
    scene,
    window.setTimeout(() => cycle(scene), period(scene) - at),
  );
}

function run(scene: Element) {
  let clock = clocks.get(scene);
  if (!clock) {
    clock = new Animation(new KeyframeEffect(null, null, { duration: period(scene), iterations: Infinity }));
    clocks.set(scene, clock);
  }
  clock.play();
  for (const animation of scene.getAnimations({ subtree: true })) if (kept(animation)) animation.play();
  cycle(scene);
}

function halt(scene: Element) {
  window.clearTimeout(cycles.get(scene));
  cycles.delete(scene);
  clocks.get(scene)?.pause();
  // play() takes an animation out of the CSS play state, so pause it here.
  for (const animation of scene.getAnimations({ subtree: true })) animation.pause();
}

// ---- Stories ----------------------------------------------------------------

const telling = new Map<Element, number>();
const resting = new Set<Element>();

function restAt(scene: Element, animations: Animation[]) {
  const named = Number((scene as HTMLElement).dataset.rest);
  if (named) return named;
  return Math.max(0, ...animations.map((a) => Number(a.effect?.getComputedTiming().endTime ?? 0)).filter(Number.isFinite));
}

// The rest frame, for good.
function rest(scene: Element) {
  window.clearTimeout(telling.get(scene));
  telling.delete(scene);
  resting.add(scene);
  const animations = story(scene);
  const at = restAt(scene, animations);
  for (const animation of animations) {
    animation.pause();
    animation.currentTime = at;
  }
}

// ---- In view and out --------------------------------------------------------

function enter(scene: Element) {
  if (scene.classList.contains('is-live')) return;
  scene.classList.add('is-live');
  if (period(scene)) run(scene);
  else if (tells(scene)) {
    if (resting.has(scene)) {
      for (const animation of scene.getAnimations({ subtree: true })) if (kept(animation)) animation.play();
    } else if (!telling.has(scene)) telling.set(scene, window.setTimeout(() => rest(scene), restAt(scene, story(scene))));
  }
}

function leave(scene: Element) {
  scene.classList.remove('is-live');
  if (period(scene)) halt(scene);
  else if (tells(scene)) {
    if (!resting.has(scene)) rest(scene);
    for (const animation of scene.getAnimations({ subtree: true })) if (kept(animation)) animation.pause();
  }
}

// A scene starts once a quarter of it is on screen and stops only when it has
// left entirely. A story not yet begun and above the screen rests; a scene
// below the screen waits for the visitor.
const observer = new IntersectionObserver(
  (entries) => {
    for (const { target, intersectionRatio, isIntersecting, boundingClientRect } of entries) {
      if (intersectionRatio >= 0.25) enter(target);
      else if (isIntersecting) continue;
      else if (target.classList.contains('is-live')) leave(target);
      else if (tells(target) && !resting.has(target) && boundingClientRect.bottom <= 0) rest(target);
    }
  },
  { threshold: [0, 0.25] },
);

const resized = new ResizeObserver((entries) => {
  for (const { target } of entries) {
    if (resting.has(target)) rest(target);
    else if (cycles.has(target)) {
      window.clearTimeout(cycles.get(target));
      cycle(target);
    } else if (clocks.has(target)) {
      const at = Number(clocks.get(target)!.currentTime) % period(target);
      for (const animation of story(target)) {
        animation.pause();
        animation.currentTime = at;
      }
    }
  }
});

let frozen: number | null = null;

function freeze(scene: Element) {
  scene.classList.add('is-live');
  for (const animation of scene.getAnimations({ subtree: true })) {
    animation.pause();
    animation.currentTime = frozen;
  }
}

function seek(ms: number) {
  frozen = ms;
  observer.disconnect();
  resized.disconnect();
  for (const timer of [...cycles.values(), ...telling.values()]) window.clearTimeout(timer);
  cycles.clear();
  telling.clear();
  for (const animation of document.getAnimations()) {
    animation.pause();
    animation.currentTime = ms;
  }
  scenes.forEach(freeze);
}

window.seek = seek;

const t = reduced ? null : new URLSearchParams(location.search).get('t');
const fonts = t === null ? null : document.fonts.ready.then(() => seek(Number(t)));

/** Takes in the scenes in `root`, which has just come into the page. */
export function adopt(root: ParentNode) {
  if (reduced) return;
  // A composition still waiting for its part (data-part) joins once filled.
  const found = [...root.querySelectorAll('[data-scene]:not([data-part])')];
  if (root instanceof Element && root.matches('[data-scene]:not([data-part])')) found.unshift(root);
  scenes.push(...found);
  if (fonts) fonts.then(() => found.forEach(freeze));
  else
    for (const scene of found) {
      observer.observe(scene);
      if (period(scene) || tells(scene)) resized.observe(scene);
    }
}

adopt(document);
