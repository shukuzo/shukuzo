// A documentation drawing's own markup, as a page's slot takes it in: no
// prolog, no doctype, no comments.
export const bareSvg = (source) =>
  source
    .replace(/<\?xml[\s\S]*?\?>/g, '')
    .replace(/<!DOCTYPE[\s\S]*?>/gi, '')
    .replace(/<!--[\s\S]*?-->/g, '')
    .trim();
