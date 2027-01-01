import { createRef } from 'react';
import { render, screen } from '@testing-library/react';
import { describe, expect, it } from 'vitest';

import type { RockUnit } from '../../packs/types';
import RocksBody from './RocksBody';
import RocksHeader from './RocksHeader';
import StructuresBody from './StructuresBody';

const UNIT: RockUnit = {
  code: 'Tt',
  description: 'Porphyritic, with lots of glass',
  id: 1,
  lithology: 'quartz monzonite',
  source: 'test',
};

describe('RocksHeader', () => {
  it('links the lithology to its definition', () => {
    render(<RocksHeader feature={UNIT} />);
    expect(screen.getByRole('button', { name: 'Quartz Monzonite' })).toBeTruthy();
  });

  it('shows the symbol of a structure next to its name', () => {
    const structure = { layer: 'folds', properties: { type: 'syncline' } };
    render(<RocksHeader feature={UNIT} structure={structure} />);
    expect(screen.getByText('Syncline').querySelector('svg')).toBeTruthy();
  });
});

describe('StructuresBody', () => {
  it('shows the symbol of each structure in its heading', () => {
    const structures = [
      { layer: 'dips', properties: { strike: 0, dip: 30 } },
      { layer: 'faults', properties: { type: 'normal' } },
    ];
    render(<StructuresBody structures={structures} citations={{}} />);
    for (const heading of screen.getAllByRole('heading')) {
      expect(heading.querySelector('svg')).toBeTruthy();
    }
  });
});

describe('RocksBody', () => {
  it('links terms in the description to their definitions', () => {
    render(<RocksBody feature={UNIT} descRef={createRef<HTMLParagraphElement>()} />);
    expect(screen.getByRole('button', { name: 'Porphyritic' })).toBeTruthy();
  });
});
