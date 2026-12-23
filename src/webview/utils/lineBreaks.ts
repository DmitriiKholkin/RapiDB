import type { TextEdit } from "../components/MonacoEditor";

const LINE_BREAK = /\r\n|\r|\n/g;
const BOM = "\uFEFF";
// The break after a line as one character, so that those of a text are a
// string with one for each line. The last line has none: "-".
const BREAKS: Partial<Record<string, string>> = {
  w: "\r\n",
  "\r": "\r",
  "\n": "\n",
};

/**
 * Monaco has one line break for the whole text and drops one leading BOM. This
 * remembers those of `original` while the text is edited: `follow` every edit,
 * then `restore` the text. A line the user did not change keeps its own break,
 * also when it moves. A new line gets the break of the line before it. The text
 * that the user started from gives exactly the original.
 */
export function trackLineBreaks(original: string) {
  // The user cannot see the BOM, so only emptying the text removes it.
  const bom = original.startsWith(BOM) ? BOM : "";
  const found = (original.includes("\r") && original.match(LINE_BREAK)) || [];
  const isMixed = found.some((lineBreak) => lineBreak !== found[0]);
  let breaks = isMixed
    ? `${found.map((lineBreak) => (lineBreak === "\r\n" ? "w" : lineBreak)).join("")}-`
    : "";
  // What edits did to the breaks, for undo and redo, which can go over many
  // edits at once. The first `done` of them are in the text.
  const splices: (Splice & { version: number })[] = [];
  let done = 0;
  let cut: Line[] = [];
  // The original as Monaco shows it.
  let shown: string | undefined;

  const replace = (line: number, count: number, added: string) => {
    breaks = breaks.slice(0, line) + added + breaks.slice(line + count);
  };

  return {
    follow(edit: TextEdit) {
      // Monaco keeps the breaks of a text with only LF or only CRLF.
      if (!isMixed && found[0] !== "\r") return;
      const { event, model, previous } = edit;
      shown ??= previous;
      if (!isMixed) return;
      const version = model.getAlternativeVersionId();
      if (!event.isUndoing && !event.isRedoing) {
        splices.length = done;
        const changed = splicesOf(event.changes, previous, breaks, cut);
        cut = changed.cut;
        for (const splice of changed.splices)
          splices.push({ ...splice, version });
      }
      while (done > 0 && splices[done - 1].version > version) {
        const { line, removed, added } = splices[--done];
        replace(line, added.length, removed);
      }
      while (done < splices.length && splices[done].version <= version) {
        const { line, removed, added } = splices[done++];
        replace(line, removed.length, added);
      }
    },
    restore(value: string): string {
      if (value === shown) return original;
      if (!value && original !== BOM) return "";
      if (!isMixed) {
        // Monaco turns a lone CR into CRLF.
        return (
          bom + (found[0] === "\r" ? value.replace(LINE_BREAK, "\r") : value)
        );
      }
      const lines = value.split(LINE_BREAK);
      let lineBreak = value.match(LINE_BREAK)?.[0] ?? "";
      let restored = bom;
      for (let i = 0; i < lines.length - 1; i++) {
        const previous = lineBreak;
        lineBreak = BREAKS[breaks[i]] ?? lineBreak;
        // Where lines were joined, a CR and an LF would become one break.
        if (previous === "\r" && lines[i] === "" && lineBreak === "\n")
          lineBreak = "\r\n";
        restored += lines[i] + lineBreak;
      }
      return restored + lines[lines.length - 1];
    },
  };
}

/** From `line` on, the breaks `removed` became `added`. */
interface Splice {
  line: number;
  removed: string;
  added: string;
}

interface Line {
  text: string;
  lineBreak: string;
  /** Its place in the part that the edit changed. */
  place: number;
}

/** Gives the first line with a text that is not in `kept` yet. */
function takeByText(lines: Line[], kept: Set<Line>) {
  const byText = new Map<string, Line[]>();
  for (let i = lines.length - 1; i >= 0; i--) {
    const same = byText.get(lines[i].text);
    if (same) same.push(lines[i]);
    else byText.set(lines[i].text, [lines[i]]);
  }
  return (text: string) => {
    const same = byText.get(text);
    let line = same?.pop();
    while (line && kept.has(line)) line = same?.pop();
    return line;
  };
}

/**
 * What an edit of `text` does to its `breaks`. The changes of an edit come from
 * the last to the first, with places from before the edit. A line that goes in
 * one place and comes in another has moved, also when a later edit brings it
 * back: `cut` has the lines that the last edit to remove any took out.
 */
function splicesOf(
  changes: TextEdit["event"]["changes"],
  text: string,
  breaks: string,
  cut: Line[],
): { splices: Splice[]; cut: Line[] } {
  const lineEnd = (offset: number) => {
    let end = offset;
    while (end < text.length && text[end] !== "\r" && text[end] !== "\n") end++;
    return end;
  };
  // Monaco moves an empty line by moving the text of its neighbour.
  const movesText =
    changes.length === 2 &&
    changes.every(
      ({ range, rangeOffset, rangeLength }) =>
        range.startColumn === 1 &&
        lineEnd(rangeOffset) === rangeOffset + rangeLength,
    );
  const removed: Line[] = [];
  const kept = new Set<Line>();
  const parts = changes
    .filter(
      ({ range, text: inserted }) =>
        movesText ||
        range.startLineNumber < range.endLineNumber ||
        /[\r\n]/.test(inserted),
    )
    .map(({ range, rangeOffset, rangeLength, text: inserted }) => {
      const line = range.startLineNumber - 1;
      const start = rangeOffset - range.startColumn + 1;
      const end = rangeOffset + rangeLength;
      const before = text
        .slice(start, lineEnd(end))
        .split(LINE_BREAK)
        .map(
          (text, place): Line => ({
            text,
            lineBreak: breaks[line + place],
            place,
          }),
        );
      const after = (
        text.slice(start, rangeOffset) +
        inserted +
        text.slice(end, lineEnd(end))
      ).split(LINE_BREAK);
      // The line that each line of `after` was. The same lines at the start and
      // the end were not edited. Of equal lines, those that come or go as whole
      // lines are before the one where the edit ends.
      const source = new Array<Line | undefined>(after.length).fill(undefined);
      let first = 0;
      let last = 0;
      let left = Math.min(before.length, after.length);
      const keep = (from: number, to: number) => {
        if (left === 0 || before[from].text !== after[to]) return false;
        source[to] = before[from];
        kept.add(before[from]);
        left--;
        return true;
      };
      const keepFirst = () => {
        while (keep(first, first)) first++;
      };
      if (range.startColumn > 1 || range.endColumn > 1) keepFirst();
      while (keep(before.length - 1 - last, after.length - 1 - last)) last++;
      keepFirst();
      for (let i = first; i < before.length - last; i++)
        removed.push(before[i]);
      return { line, before, after, source };
    });

  // Other lines that are the same have moved.
  const takeRemoved = takeByText(removed, kept);
  const takeCut = takeByText(cut, kept);
  for (const { before, after, source } of parts) {
    let next: Line | undefined = before[0];
    for (const [i, text] of after.entries()) {
      // Of equal lines, the one that follows the line before.
      if (next?.text === text && !kept.has(next)) source[i] ??= next;
      source[i] ??= takeRemoved(text);
      // The break after the last line was not part of the edit.
      if (text && (i < after.length - 1 || kept.has(before[before.length - 1])))
        source[i] ??= takeCut(text);
      const line: Line | undefined = source[i];
      if (!line) continue;
      kept.add(line);
      if (before[line.place] === line) next = before[line.place + 1];
    }
  }

  // The rest changed in place, or is new and gets the break before it.
  const splices: Splice[] = [];
  for (const { line, before, source } of parts) {
    let next = 0;
    let { lineBreak } = before[0];
    let added = "";
    for (const [i, moved] of source.entries()) {
      const isLast = i === source.length - 1;
      const inPlace = before[isLast ? before.length - 1 : next];
      const from =
        moved ?? (isLast || !kept.has(inPlace) ? inPlace : undefined);
      if (from) {
        kept.add(from);
        lineBreak = from.lineBreak;
        if (before[from.place] === from) next = from.place + 1;
      }
      added += lineBreak;
    }
    // With two changes in one line, its end is part of the later one.
    const later = splices[splices.length - 1];
    if (later?.line === line + before.length - 1)
      added = added.slice(0, -1) + later.added[0];
    const removed = before.map((line) => line.lineBreak).join("");
    splices.push({ line, removed, added });
  }
  const isCut = removed.some((line) => !kept.has(line));
  return { splices, cut: isCut ? removed : cut };
}
