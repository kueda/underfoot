import { describe, expect, it } from 'vitest';

import glossary from './glossary';

describe('glossary', () => {
  it('has a definition for every term, and only links to Wikipedia', () => {
    const incomplete = glossary.filter(({ definition, source }) => (
      !/^[A-Z].*\.$/.test(definition)
      || (source && !source.startsWith('https://en.wikipedia.org/wiki/'))
    ));
    expect(incomplete).toEqual([]);
  });

  it('does not list a word under more than one term', () => {
    const words = glossary.flatMap(({ term, variants = [] }) => [term, ...variants]);
    const duplicates = words.filter((word, i) => words.indexOf(word) !== i);
    expect(duplicates).toEqual([]);
  });
});
