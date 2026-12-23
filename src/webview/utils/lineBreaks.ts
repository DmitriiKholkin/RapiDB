const LINE_BREAK = /\r\n|\r|\n/g;
const BOM = "\uFEFF";

/**
 * Monaco has one line break for the whole text and drops a leading BOM.
 * Returns the edited text with the BOM back and with the original break after
 * every line the user did not change. A new line gets the break of the line
 * before it, or at the start Monaco's (the most frequent one). Undoing every
 * edit gives exactly the original.
 */
export function restoreLineBreaks(original: string, edited: string): string {
  // The user cannot see the BOM, so only emptying the cell removes it.
  if (original.startsWith(BOM)) {
    const text = restoreLineBreaks(original.slice(1), edited);
    return text || original === BOM ? BOM + text : text;
  }
  const breaks = original.match(LINE_BREAK);
  if (!breaks) return edited;
  if (breaks.every((lineBreak) => lineBreak === breaks[0])) {
    // Monaco turns a lone CR into CRLF.
    return breaks[0] === "\r" ? edited.replace(LINE_BREAK, "\r") : edited;
  }
  const lines = edited.split(LINE_BREAK);
  const source = matchLines(original.split(LINE_BREAK), lines);
  let lineBreak = edited.match(/\r?\n/)?.[0] ?? "";
  let text = "";
  for (let i = 0; i < lines.length - 1; i++) {
    const previous = lineBreak;
    lineBreak = breaks[source[i]] ?? lineBreak;
    // Where lines were joined, a CR and an LF would become one break.
    if (previous === "\r" && lines[i] === "" && lineBreak === "\n")
      lineBreak = "\r\n";
    text += lines[i] + lineBreak;
  }
  return text + lines[lines.length - 1];
}

/**
 * For every line of `b`, the index of the line of `a` it came from, or -1.
 *
 * Common lines at the start and the end match first. In between, lines that
 * occur once in both texts match in order (patience diff), and each part
 * between them is matched the same way. The work is limited: some repetitive
 * texts take a round for every few lines, and Apply must not freeze.
 */
function matchLines(a: string[], b: string[]): Int32Array {
  const source = new Int32Array(b.length).fill(-1);
  const parts = [[0, a.length, 0, b.length]];
  let budget = 32 * (a.length + b.length);
  for (let part = parts.pop(); part; part = parts.pop()) {
    let [aStart, aEnd, bStart, bEnd] = part;
    while (aStart < aEnd && bStart < bEnd && a[aStart] === b[bStart]) {
      source[bStart++] = aStart++;
    }
    while (aStart < aEnd && bStart < bEnd && a[aEnd - 1] === b[bEnd - 1]) {
      source[--bEnd] = --aEnd;
    }
    if (aStart === aEnd || bStart === bEnd) continue;
    budget -= aEnd - aStart + (bEnd - bStart);
    const anchors =
      budget > 0 ? uniqueCommonLines(a, b, aStart, aEnd, bStart, bEnd) : [];
    if (anchors.length === 0) {
      // Lines changed in place. With lines added or removed among them, only
      // the break after the last one is known.
      const inPlace = aEnd - aStart === bEnd - bStart;
      for (let i = bStart; inPlace && i < bEnd; i++) {
        source[i] = aStart + i - bStart;
      }
      source[bEnd - 1] = aEnd - 1;
      continue;
    }
    for (const [aLine, bLine] of anchors) {
      parts.push([aStart, aLine, bStart, bLine]);
      [aStart, bStart] = [aLine, bLine];
    }
    // Starts with the last anchor itself, as the parts above do with theirs.
    parts.push([aStart, aEnd, bStart, bEnd]);
  }
  return source;
}

/** The longest run, in order in both texts, of lines that are unique in both. */
function uniqueCommonLines(
  a: string[],
  b: string[],
  aStart: number,
  aEnd: number,
  bStart: number,
  bEnd: number,
): [aLine: number, bLine: number][] {
  const inA = lineIndex(a, aStart, aEnd);
  const inB = lineIndex(b, bStart, bEnd);
  // Longest increasing subsequence of the lines' places in b.
  const tails: { aLine: number; bLine: number; previous?: Tail }[] = [];
  type Tail = (typeof tails)[number];
  for (const [line, aLine] of inA) {
    const bLine = inB.get(line);
    if (aLine < 0 || bLine === undefined || bLine < 0) continue;
    let low = 0;
    let high = tails.length;
    while (low < high) {
      const middle = (low + high) >> 1;
      if (tails[middle].bLine < bLine) low = middle + 1;
      else high = middle;
    }
    tails[low] = { aLine, bLine, previous: tails[low - 1] };
  }
  const run: [number, number][] = [];
  for (let tail = tails.at(-1); tail; tail = tail.previous) {
    run.push([tail.aLine, tail.bLine]);
  }
  return run.reverse();
}

/** Where each line is, or -1 when it occurs more than once. */
function lineIndex(lines: string[], start: number, end: number) {
  const index = new Map<string, number>();
  for (let i = start; i < end; i++) {
    index.set(lines[i], index.has(lines[i]) ? -1 : i);
  }
  return index;
}
