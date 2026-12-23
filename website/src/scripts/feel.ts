// Feel: how the page answers the visitor. In a drawing the blocks' eyes follow
// the pointer, and a poke makes a block hop with happy eyes, a sealed file
// open one eye and the storehouse squash. The theme turns from its switch,
// and the masthead's seal returns to the top.
//
// The page is complete without this script. Under reduced motion only what
// does not move stays: the return to the top.
// Work happens in animation frames, and only while something changes; the
// moves themselves are CSS (feel.css).

const doc = document;
const html = doc.documentElement;
const still = matchMedia('(prefers-reduced-motion: reduce)').matches;
const frame = requestAnimationFrame;
const SVG = 'http://www.w3.org/2000/svg';
const on = (
  target: EventTarget,
  type: string,
  listener: (event: any) => void,
  options: AddEventListenerOptions = { passive: true },
) => target.addEventListener(type, listener, options);

// A class that plays its own keyframes (class name = keyframes name), then
// leaves; `done` cleans up after it.
const ends = new Map<Element, () => void>();
const play = (el: Element, name: string, done?: () => void) => {
  el.classList.add(name);
  ends.set(el, () => {
    el.classList.remove(name);
    done?.();
  });
};
const ended = (event: AnimationEvent) => {
  const done = ends.get(event.target as Element);
  if (done && event.animationName.startsWith('feel-')) {
    ends.delete(event.target as Element);
    done();
  }
};
on(doc, 'animationend', ended);
on(doc, 'animationcancel', ended);

// ---- The cast watches ------------------------------------------------------

// An eye is a rectangle; these read it as the dot it stands for.
const dot = (eye: SVGRectElement) => {
  const [w, h] = [eye.width.baseVal.value, eye.height.baseVal.value];
  return { cx: eye.x.baseVal.value + w / 2, cy: eye.y.baseVal.value + h / 2, rx: w / 2, ry: h / 2 };
};
let scene: Element | null = null;
let pairs: SVGGraphicsElement[] = [];
let room: number[][] = [];
let px = 0;
let py = 0;
let queued = 0;
let hold = 0;

// How far a pair may look each way (left, right, up, down) as a share of its
// reach in feel.css (17 % of its width, 30 % of its height), so that a pair
// drawn glancing to one side stays clear of the face's edge. The face is u
// wide and 0.85 u tall in the pair's own units; the dots stand at 0.32 u and
// 0.68 u, as Block draws them.
const span = (pair: Element) => {
  const [first, second] = pair.querySelectorAll<SVGRectElement>('.cast-eye');
  if (!second) return [1, 1, 1, 1];
  const [a, b] = [dot(first), dot(second)];
  const [x0, x1, y] = [a.cx, b.cx, a.cy];
  const { rx, ry } = a;
  const u = (x1 - x0) / 0.36;
  const [reachX, reachY] = [0.17 * (x1 - x0 + 2 * rx), 0.3 * 2 * ry];
  const edge = 2.5;
  return [x0 - rx - edge, u - x1 - rx - edge, y - ry - edge, 0.85 * u - y - ry - edge].map((free, i) =>
    Math.max(0, Math.min(1, free / (i < 2 ? reachX : reachY))),
  );
};

// Each pair of eyes turns toward the pointer: fully once it is eight pairs'
// widths away, proportionally nearer in. Read every pair, then write.
const aim = () => {
  queued = 0;
  const boxes = pairs.map((pair) => pair.getBoundingClientRect());
  pairs.forEach((pair, i) => {
    const { x, y, width, height } = boxes[i];
    if (!width) return;
    const [left, right, up, down] = room[i];
    const dx = px - x - width / 2;
    const dy = py - y - height / 2;
    const k = 1 / Math.max(Math.hypot(dx, dy), 8 * width);
    pair.style.setProperty('--look-x', Math.max(-left, Math.min(right, dx * k)).toFixed(2));
    pair.style.setProperty('--look-y', Math.max(-up, Math.min(down, dy * k)).toFixed(2));
  });
};
const rest = () => {
  for (const pair of pairs) pair.style.removeProperty('--look-x'), pair.style.removeProperty('--look-y');
  scene = null;
  pairs = [];
};
const watch = (target: EventTarget | null, x: number, y: number) => {
  const now = (target as Element).closest?.('[data-scene]') ?? null;
  if (now !== scene) {
    rest();
    scene = now;
    if (now) pairs = [...now.querySelectorAll<SVGGraphicsElement>('.cast-look')];
    room = pairs.map(span);
  }
  px = x;
  py = y;
  if (pairs.length && !queued) queued = frame(aim);
};

// ---- The cast answers a poke -------------------------------------------------

const CAST = '.cast-block,.cast-sealed,.cast-kura';
const CONTROL = 'a,button,input,select,textarea,label,summary,[tabindex]';
const shown = (el: Element) => {
  for (let e: Element | null = el; e && e.namespaceURI === SVG; e = e.parentElement)
    if (+getComputedStyle(e).opacity < 0.5) return false;
  return true;
};

// One hop or squash, on the plain group just inside the character's body, and
// only while the drawing is not moving the character itself.
const bounce = (who: Element, name: string) => {
  const poke = who.querySelector('.cast-poke');
  if (!poke || ends.has(poke)) return;
  const a = who.getBoundingClientRect();
  frame(() => {
    const b = who.getBoundingClientRect();
    if (a.x === b.x && a.y === b.y && a.width === b.width && a.height === b.height) play(poke, name);
  });
};

// Happy eyes: two raised lids over the eyes, lying on the face as the cast
// draws them (lidStep in cast.ts).
const joy = (block: Element) => {
  const dots = block.querySelectorAll<SVGRectElement>('.cast-eye');
  const body = block.querySelector('.cast-body');
  if (dots.length !== 2 || !body || block.classList.contains('feel-joy')) return;
  const m = dots[0].closest<SVGGraphicsElement>('[transform]')!.transform.baseVal.consolidate()!.matrix;
  const [p, q] = [...dots].map((eye) => [dot(eye).cx, dot(eye).cy]);
  // A wide eye is a square, 1.45 times an awake one's half width.
  const first = dot(dots[0]);
  const r = first.rx === first.ry ? first.rx / 1.45 : first.rx;
  const apart = Math.max((0.2 * (q[0] - p[0])) / 0.36, 2.4 * r);
  // Centred on the eyes, but kept clear of the face's edges: a glancing pair
  // sits near one edge, and the lids stand wider than the eyes. The face's x
  // is foreshortened (m.a), so the gap to the outline, both strokes and a
  // unit of air, is measured on screen. A face too narrow for that keeps its
  // eyes: the block only hops.
  const stroke = +(body.getAttribute('stroke-width') ?? 3);
  const width = Math.max(1.7, 0.75 * stroke);
  const [half, step] = [1.5 * r, width];
  const u = (q[0] - p[0]) / 0.36;
  const edge = apart + half + (stroke / 2 + width / 2 + 1) / m.a;
  if (edge > u / 2) return;
  const mx = Math.min(Math.max((p[0] + q[0]) / 2, edge), u - edge);
  const at = (x: number, y: number) => `${m.a * x + m.c * y + m.e} ${m.b * x + m.d * y + m.f}`;
  const [ends, middle] = [p[1] + step / 2, p[1] - step / 2];
  let d = '';
  for (const side of [-apart, apart]) {
    const x = mx + side;
    d += `M${at(x - half, ends)}L${at(x - half / 2, ends)}L${at(x - half / 2, middle)}L${at(x + half / 2, middle)}L${at(x + half / 2, ends)}L${at(x + half, ends)}`;
  }
  const arcs = doc.createElementNS(SVG, 'path');
  arcs.setAttribute('class', 'cast-lid');
  arcs.setAttribute('d', d);
  arcs.setAttribute('stroke-width', `${width}`);
  (block.querySelector('.cast-poke') ?? body).append(arcs);
  block.classList.add('feel-joy');
  play(arcs, 'feel-smile', () => {
    arcs.remove();
    block.classList.remove('feel-joy');
  });
};

// A sealed file opens its right eye, the one the file holds in its edge
// (Sealed.astro), then sleeps again. A file whose edge shows under 6 px has
// no room for an eye; it lifts a hair, with the files above it, and settles.
const wink = (stack: Element, hit: Element) => {
  const files = [...stack.querySelectorAll('.cast-file')];
  const file = hit.closest('.cast-file') ?? files[files.length - 1];
  if (!file || file.classList.contains('cast-winking') || ends.has(file)) return;
  const eye = file.querySelector<SVGGraphicsElement>('.cast-wink');
  const m = eye?.getScreenCTM();
  if (eye && m && +eye.dataset.edge! * Math.hypot(m.c, m.d) >= 6) {
    const dot = eye.firstElementChild!;
    file.classList.add('cast-winking');
    play(dot, 'feel-wink', () => file.classList.remove('cast-winking'));
    return;
  }
  const above = [...files.slice(files.indexOf(file)), ...stack.querySelectorAll('.cast-seal')];
  if (above.some((el) => ends.has(el))) return;
  for (const el of above) play(el, 'feel-lift');
};

const poke = (event: MouseEvent) => {
  if ((event.target as Element).closest?.(CONTROL)) return;
  for (const el of doc.elementsFromPoint(event.clientX, event.clientY)) {
    if (!(el instanceof SVGElement)) return;
    if (!shown(el)) continue;
    const who = el.closest(CAST);
    if (!who) return;
    const kind = who.classList;
    if (kind.contains('cast-kura')) bounce(who, 'feel-squash');
    else if (kind.contains('cast-sealed')) wink(who, el);
    else if (!kind.contains('cast-ghost')) joy(who), bounce(who, 'feel-hop');
    return;
  }
};

if (!still) {
  let mouse = true;
  on(doc, 'pointermove', (event: PointerEvent) => {
    if (event.pointerType !== 'touch') watch(event.target, event.clientX, event.clientY);
  });
  on(html, 'pointerleave', rest);
  on(doc, 'pointerdown', (event: PointerEvent) => {
    mouse = event.pointerType === 'mouse';
    if (mouse && event.button === 0) poke(event);
  });
  // Touch pokes and glances wait for a tap, so a scroll never pokes.
  on(doc, 'click', (event: MouseEvent) => {
    if (mouse || !event.isTrusted) return;
    poke(event);
    watch(event.target, event.clientX, event.clientY);
    clearTimeout(hold);
    hold = window.setTimeout(rest, 1000);
  });
  // Lets :active show on iOS.
  on(doc, 'touchstart', () => {});
}

// ---- The theme turns down a stair -------------------------------------------

// The masthead's switch changes the theme; here that change becomes a view
// transition, the new field coming down from the switch's corner as the stair
// the switch itself draws: six rows, each a step behind the one above, one
// step to a frame.
// The click is caught on its way down to the switch, and let through again
// inside the transition.
const swatch = doc.querySelector<HTMLElement>('.theme-switch');
let through = false;
if (swatch && doc.startViewTransition && !still)
  on(
    doc,
    'click',
    (event: MouseEvent) => {
      if (through || event.target !== swatch) return;
      event.stopPropagation();
      const [ROWS, COLS] = [6, 8];
      const stair = (frame: number) => {
        const edge = (row: number) => 100 - Math.max(0, Math.min(COLS, frame - row)) * (100 / COLS);
        const steps = Array.from({ length: ROWS }, (_, row) =>
          [row, row + 1].map((line) => `${edge(row)}% ${(line * 100) / ROWS}%`).join(','),
        );
        return `polygon(100% 0,${steps.join(',')},100% 100%)`;
      };
      const frames = Array.from({ length: ROWS + COLS + 1 }, (_, frame) => ({ clipPath: stair(frame), easing: 'step-end' }));
      doc
        .startViewTransition(() => {
          through = true;
          swatch.click();
          through = false;
        })
        .ready.then(() =>
          html.animate(frames, { duration: 320, pseudoElement: '::view-transition-new(root)' }),
        );
    },
    { capture: true },
  );

// The seal returns to the top of this page rather than loading it again.
on(
  doc,
  'click',
  (event: MouseEvent) => {
    const brand = (event.target as Element).closest?.<HTMLAnchorElement>('.masthead .brand');
    if (!brand || brand.pathname !== location.pathname || event.metaKey || event.ctrlKey || event.shiftKey) return;
    event.preventDefault();
    scrollTo(0, 0);
    if (location.hash) history.pushState(null, '', location.pathname + location.search);
  },
  {},
);

export {};
