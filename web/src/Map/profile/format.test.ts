import { describe, expect, it } from 'vitest';

import { withoutAge } from './format';

describe('withoutAge', () => {
  it('leaves off the age', () => {
    expect(withoutAge('Neroly Sandstone (late Miocene)')).toBe('Neroly Sandstone');
  });

  it('keeps other things in parentheses', () => {
    for (const title of [
      'Mullholland Formation of Ham (1952)',
      'Moraga Formation (late Miocene), interflow rocks',
    ]) expect(withoutAge(title)).toBe(title);
  });
});
