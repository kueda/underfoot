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

  it('shows a profile instead of what is under the crosshairs', () => {
    vi.stubGlobal('ResizeObserver', class {
      observe() {}
      disconnect() {}
    });
    // jsdom has no layout. The description is much shorter than the sheet.
    vi.spyOn(Element.prototype, 'clientHeight', 'get').mockImplementation(function (this: Element) {
      return this.classList.contains('MapBottomSheetBody') ? 700 : 100;
    });
    const onClose = vi.fn();
    const onFollowTrailsChange = vi.fn();
    const profileView = {
      profile: {
        length: 2000,
        elevations: [100, 200],
        units: [{ id: 2, lithology: 'shale', start: 0, end: 2000 }],
        faults: [{ distance: 1000, properties: { type: 'thrust' } }],
        dips: [],
      },
      units: { 2: { ...UNIT, id: 2, code: 'Ks', title: 'Some Shale', lithology: 'shale' } },
      position: 0.5,
      onPositionChange: () => {},
      pointCount: 2,
      followTrails: true,
      trailFound: false,
      onFollowTrailsChange,
      onClose,
    };
    const { rerender } = render(
      <MapBottomSheet feature={UNIT} mapType="rocks" profileView={profileView} />,
    );
    const heading = () => document.querySelector('.MapBottomSheetHeader h3')?.textContent;
    expect(heading()).toBe('Some Shale');
    expect(screen.getByText('150 m')).toBeTruthy();
    expect(screen.getByText('1 of 2 km')).toBeTruthy();
    expect(screen.getByText('Thrust fault')).toBeTruthy();
    expect(screen.getByRole('button', { name: /Some Shale$/ })).toBeTruthy();

    expect(screen.getByText('None connect A and B')).toBeTruthy();
    fireEvent.click(screen.getByLabelText('Follow trails'));
    expect(onFollowTrailsChange).toHaveBeenCalledWith(false);

    // The chart, units, and description might not all fit
    const sheet = document.querySelector('.MapBottomSheet');
    expect(sheet?.classList).not.toContain('scrollable');
    fireEvent.click(screen.getByRole('button', { name: 'show full feature properties' }));
    expect(sheet?.classList).toContain('scrollable');

    fireEvent.click(screen.getByRole('button', { name: 'close profile' }));
    expect(onClose).toHaveBeenCalledOnce();

    rerender(<MapBottomSheet feature={UNIT} mapType="rocks" />);
    expect(screen.queryByRole('slider')).toBeNull();
    expect(heading()).toBe('Unknown');
  });

  it('stays open when the window changes size', () => {
    const { rerender } = render(<MapBottomSheet feature={UNIT} mapType="rocks" />);
    fireEvent.click(screen.getByRole('button', { name: 'show full feature properties' }));
    const sheet = document.querySelector('.MapBottomSheet');
    expect(sheet?.classList).toContain('open');

    vi.stubGlobal('innerHeight', 300);
    rerender(<MapBottomSheet feature={{ ...UNIT, id: 2 }} mapType="rocks" />);
    expect(sheet?.classList).toContain('open');
  });
});
