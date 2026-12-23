// Where each drawing lives on its own. A page carries only a slot for a
// drawing; the drawing is a page of its own under /d/, fetched when the slot
// nears the screen, so no page's first bytes go to pictures.

/** The address of a drawing, by its component's name and its own `name` prop. */
export const drawingHref = (name: string, variant?: unknown) =>
  `/d/${[name, variant].filter(Boolean).join('-').toLowerCase()}/`;
