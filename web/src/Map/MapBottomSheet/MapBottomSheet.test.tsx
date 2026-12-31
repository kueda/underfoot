import { fireEvent, render, screen } from '@testing-library/react';
import { beforeEach, describe, expect, it, vi } from 'vitest';

import type { RockUnit } from '../../packs/types';
import MapBottomSheet from './MapBottomSheet';

const UNIT: RockUnit = {
  code: 'Tt',
  description: 'Porphyritic, with lots of glass',
  id: 1,
  lithology: 'tuff',
  source: 'test',
};

describe('MapBottomSheet', () => {
  beforeEach(() => {
    // The drawer uses this, but jsdom doesn't have it
    vi.stubGlobal('matchMedia', () => ({
      addEventListener: () => {},
      matches: false,
      removeEventListener: () => {},
    }));
  });

  it('keeps a definition open when the map moves to a unit without the term', () => {
    const { rerender } = render(<MapBottomSheet feature={UNIT} mapType="rocks" />);
    fireEvent.click(screen.getByText('Porphyritic'));
    expect(screen.getByRole('dialog', { name: 'Porphyritic' })).toBeTruthy();

    rerender(
      <MapBottomSheet feature={{ ...UNIT, id: 2, description: undefined }} mapType="rocks" />,
    );
    expect(screen.getByRole('dialog', { name: 'Porphyritic' })).toBeTruthy();

    rerender(<MapBottomSheet feature={undefined} mapType="rocks" />);
    expect(screen.getByRole('dialog', { name: 'Porphyritic' })).toBeTruthy();
  });
});
