import { describe, expect, it } from 'vitest';

import splitByTerms from './splitByTerms';
import type { GlossaryEntry } from './types';

function entry(term: string, variants?: string[]): GlossaryEntry {
  return { term, variants, definition: `About ${term}`, source: 'https://example.com' };
}

const TUFF = entry('tuff', ['tuffaceous']);
const MONZONITE = entry('monzonite');
const QUARTZ_MONZONITE = entry('quartz monzonite');
const CROSS_BEDDING = entry('cross-bedding', ['cross-bedded']);
const ENTRIES = [TUFF, MONZONITE, QUARTZ_MONZONITE, CROSS_BEDDING];

// The text and term of each part that matched an entry
function matches(text: string) {
  return splitByTerms(text, ENTRIES)
    .filter(part => part.entry)
    .map(part => [part.text, part.entry?.term]);
}

describe('splitByTerms', () => {
  it('splits text around the terms in it', () => {
    expect(splitByTerms('Light tuff, massive', ENTRIES)).toEqual([
      { text: 'Light ' },
      { text: 'tuff', entry: TUFF },
      { text: ', massive' },
    ]);
  });

  it('returns text without terms whole', () => {
    expect(splitByTerms('Brown and loose', ENTRIES)).toEqual([{ text: 'Brown and loose' }]);
  });

  it('keeps all of the text', () => {
    const text = 'Tuff and tuffs. Quartz monzonite; cross-bedded tuff';
    expect(splitByTerms(text, ENTRIES).map(part => part.text).join('')).toBe(text);
  });

  it('ignores case', () => {
    expect(matches('TUFF')).toEqual([['TUFF', 'tuff']]);
  });

  it('matches plurals and variants', () => {
    expect(matches('Tuffs')).toEqual([['Tuffs', 'tuff']]);
    expect(matches('tuffaceous shale')).toEqual([['tuffaceous', 'tuff']]);
  });

  it('only matches whole words', () => {
    expect(matches('stuffy tufflike')).toEqual([]);
  });

  it('matches parts of hyphenated words', () => {
    expect(matches('tuff-rich')).toEqual([['tuff', 'tuff']]);
  });

  it('prefers the longest term', () => {
    expect(matches('quartz monzonite')).toEqual([['quartz monzonite', 'quartz monzonite']]);
  });

  it('treats hyphens, spaces, and line breaks between words the same', () => {
    expect(matches('cross bedded')).toEqual([['cross bedded', 'cross-bedding']]);
    expect(matches('quartz\nmonzonite')).toEqual([['quartz\nmonzonite', 'quartz monzonite']]);
  });

  it('only matches the first mention of an entry', () => {
    expect(matches('Tuff, tuffaceous sandstone, and monzonite')).toEqual([
      ['Tuff', 'tuff'],
      ['monzonite', 'monzonite'],
    ]);
  });
});
