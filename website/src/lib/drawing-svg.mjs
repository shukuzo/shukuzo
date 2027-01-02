// A documentation drawing's own markup, as a page's slot takes it in: no
// prolog, no doctype, no comments.
export const bareSvg = (source) => {
  let out = source;
  let prev;
  do {
    prev = out;
    out = out
      .replace(/<\?xml[\s\S]*?\?>/gi, '')
      .replace(/<!DOCTYPE[\s\S]*?>/gi, '')
      .replace(/<!--[\s\S]*?-->/g, '');
  } while (out !== prev);
  return out.trim();
};
