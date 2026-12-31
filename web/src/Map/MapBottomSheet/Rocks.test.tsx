import { createRef } from 'react';
import { render, screen } from '@testing-library/react';
import { describe, expect, it } from 'vitest';

import type { RockUnit } from '../../packs/types';
import RocksBody from './RocksBody';
import RocksHeader from './RocksHeader';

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
});

describe('RocksBody', () => {
  it('links terms in the description to their definitions', () => {
    render(<RocksBody feature={UNIT} descRef={createRef<HTMLParagraphElement>()} />);
    expect(screen.getByRole('button', { name: 'Porphyritic' })).toBeTruthy();
  });
});
