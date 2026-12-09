const tty = process.stdout.isTTY && !process.env.NO_COLOR;
const paint = (code) => (text) => (tty ? `\x1b[${code}m${text}\x1b[0m` : text);
export const bold = paint('1');
export const dim = paint('2');
export const green = paint('32');
export const red = paint('31');
export const yellow = paint('33');

const visible = (text) => text.replace(/\x1b\[[0-9;]*m/g, '').length;
const pad = (text, width, right) => (right ? ' '.repeat(width - visible(text)) + text : text + ' '.repeat(width - visible(text)));

/** A box-drawn table. `columns` are `{ title, right }`; every row is an array of strings. */
export function table(columns, rows) {
  const widths = columns.map((col, i) => Math.max(visible(col.title), ...rows.map((row) => visible(row[i]))));
  const line = (left, mid, right) => left + widths.map((w) => '─'.repeat(w + 2)).join(mid) + right;
  const render = (cells, isHeader) => `│${cells.map((cell, i) => ` ${pad(isHeader ? bold(cell) : cell, widths[i], columns[i].right)} `).join('│')}│`;
  return [
    line('┌', '┬', '┐'),
    render(columns.map((col) => col.title), true),
    line('├', '┼', '┤'),
    ...rows.map((row) => render(row)),
    line('└', '┴', '┘'),
  ].join('\n');
}

export const integer = (n) => Math.round(n).toLocaleString('en-US');

export function bytes(n) {
  if (n == null) return '–';
  if (n < 1024 * 1024) {
    const kib = n / 1024;
    return `${kib.toFixed(kib < 100 ? 1 : 0)} KiB`;
  }
  const mib = n / 1024 / 1024;
  return mib >= 1024 ? `${(mib / 1024).toFixed(2)} GiB` : `${mib.toFixed(mib < 100 ? 1 : 0)} MiB`;
}

export function duration(ms) {
  if (ms == null) return '–';
  if (ms < 1) return `${ms.toFixed(2)} ms`;
  if (ms < 100) return `${ms.toFixed(1)} ms`;
  if (ms < 1000) return `${Math.round(ms)} ms`;
  return `${(ms / 1000).toFixed(2)} s`;
}

export const percent = (n) => (n == null ? '–' : `${n.toFixed(n < 10 ? 1 : 0)}%`);
/**
 * A share of the offered tokens, as percent() shows it, except that it never rounds up to 99% (kept up)
 * or 90% from below: 98.82 is 98.8%, not the 99% the report would then call falling behind.
 */
export const share = (n) => {
  if (n == null) return '–';
  const shown = Number(n.toFixed(n < 10 ? 1 : 0));
  return [99, 90].some((level) => n < level && shown >= level) ? `${(Math.floor(n * 10) / 10).toFixed(1)}%` : percent(n);
};

/** Parses `2g`, `512m`, `1.5gb`… into bytes, the way Docker reads memory limits. */
export function parseSize(text) {
  const match = /^(\d+(?:\.\d+)?)\s*([kmg]?)b?$/i.exec(String(text).trim());
  if (!match) throw new Error(`invalid size "${text}", expected e.g. 2g or 512m`);
  return Math.round(Number(match[1]) * 1024 ** ' kmg'.indexOf((match[2] || ' ').toLowerCase()));
}
