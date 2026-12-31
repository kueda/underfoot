import { escapeRegExp } from 'lodash';

import type { GlossaryEntry } from './types';

export interface TextPart {
  text: string;
  // The glossary entry the text matches, if any
  entry?: GlossaryEntry;
}

// Sources aren't consistent about hyphens, e.g. "cross-bedded" and "cross bedded"
const SEPARATORS = /[\s-]+/g;

function normalize(text: string) {
  return text.toLowerCase().replace(SEPARATORS, ' ');
}

// Splits text into parts that match glossary entries and the text between them. Only the first
// mention of each entry matches, so long descriptions don't fill up with links.
export default function splitByTerms(text: string, entries: GlossaryEntry[]): TextPart[] {
  const entriesByWords = new Map(entries.flatMap(entry => (
    [entry.term, ...(entry.variants || [])].map(words => [normalize(words), entry] as const)
  )));
  // The first alternative that matches wins, so longer ones have to come first
  const alternatives = [...entriesByWords.keys()]
    .sort((a, b) => b.length - a.length)
    .map(words => escapeRegExp(words).replace(/ /g, '[\\s-]+'));
  const pattern = new RegExp(`\\b(${alternatives.join('|')})s?\\b`, 'gi');

  const parts: TextPart[] = [];
  const seen = new Set<GlossaryEntry>();
  let end = 0;
  for (const match of text.matchAll(pattern)) {
    const entry = entriesByWords.get(normalize(match[1]));
    if (!entry || seen.has(entry)) continue;
    seen.add(entry);
    if (match.index > end) parts.push({ text: text.slice(end, match.index) });
    parts.push({ text: match[0], entry });
    end = match.index + match[0].length;
  }
  if (end < text.length) parts.push({ text: text.slice(end) });
  return parts;
}
