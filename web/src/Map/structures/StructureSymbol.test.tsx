import { render } from '@testing-library/react';
import { describe, expect, it } from 'vitest';

import { patternUrl } from '../pattern';
import type { Structure } from './describe';
import StructureSymbol from './StructureSymbol';
import { STRUCTURE_SYMBOLS } from './styles';

function renderSymbol(layer: string, properties: Structure['properties'] = {}) {
  const { container } = render(<StructureSymbol structure={{ layer, properties }} />);
  const images = [...container.querySelectorAll('image')];
  return {
    line: container.querySelector('line'),
    images,
    urls: images.map(image => image.getAttribute('href')),
  };
}

function urlFor(name: string) {
  const { shape, color } = STRUCTURE_SYMBOLS[name];
  return patternUrl(shape, color);
}

describe('StructureSymbol', () => {
  it('draws faults solid, dashed, or dotted like the map does', () => {
    expect(renderSymbol('faults', { certainty: 'certain' }).line?.getAttribute('stroke-dasharray'))
      .toBeNull();
    // Dashes on the map are in multiples of the line's width
    expect(renderSymbol('faults', { certainty: 'inferred' }).line?.getAttribute('stroke-dasharray'))
      .toBe('8 4');
    const { line } = renderSymbol('faults', { certainty: 'concealed' });
    expect(line?.getAttribute('stroke-dasharray')).toBe('0 4');
    expect(line?.getAttribute('stroke-linecap')).toBe('round');
  });

  it('only puts triangles on faults that have them on the map', () => {
    expect(renderSymbol('faults', { type: 'thrust', dip_side: 'right' }).urls)
      .toContain(urlFor('fault-tooth'));
    expect(renderSymbol('faults', { type: 'thrust' }).images).toHaveLength(0);
  });

  it.each(['anticline', 'syncline'])('draws the arrows of an %s', type => {
    const { line, urls } = renderSymbol('folds', { type });
    expect(line).not.toBeNull();
    expect(urls).toEqual([urlFor(type)]);
  });

  it('turns strike and dip symbols to their strike', () => {
    const { line, images, urls } = renderSymbol('dips', { strike: 310, dip: 30 });
    expect(line).toBeNull();
    expect(urls).toEqual([urlFor('dip')]);
    expect(images[0].getAttribute('transform')).toMatch(/^rotate\(310 /);
  });
});
