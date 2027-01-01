import { fireEvent, render, screen } from '@testing-library/react';
import { describe, expect, it, vi } from 'vitest';

import ProfileUnits from './ProfileUnits';
import type { Profile } from './profile';

const PROFILE: Profile = {
  length: 1000,
  units: [
    { id: 1, lithology: 'shale', start: 0, end: 600 },
    { id: 2, lithology: 'tuff', start: 600, end: 610 },
    { id: 1, lithology: 'shale', start: 610, end: 900 },
    { id: 3, lithology: 'shale', start: 900, end: 1000 },
  ],
  faults: [],
  dips: [],
};
const TITLES = { 1: 'Neroly Sandstone (late Miocene)', 2: 'Tuff' };

function renderUnits(position = 0.5, titles: Record<number, string> = TITLES) {
  const onPositionChange = vi.fn();
  render(
    <ProfileUnits
      profile={PROFILE}
      titles={titles}
      position={position}
      onPositionChange={onPositionChange}
    />,
  );
  return { onPositionChange, buttons: screen.getAllByRole('button') };
}

describe('ProfileUnits', () => {
  it('numbers each unit once, in order, without ages', () => {
    const { buttons } = renderUnits();
    expect(buttons.map(button => button.textContent))
      .toEqual(['1Neroly Sandstone', '2Tuff', '3Unknown']);
  });

  it('keeps ages that tell units apart', () => {
    const { buttons } = renderUnits(0.5, {
      1: 'Alluvium (Holocene)', 2: 'Tuff (Miocene)', 3: 'Alluvium (Pleistocene)',
    });
    expect(buttons.map(button => button.textContent))
      .toEqual(['1Alluvium (Holocene)', '2Tuff', '3Alluvium (Pleistocene)']);
  });

  it('only marks the unit at the marked spot', () => {
    const { buttons } = renderUnits(0.7);
    expect(buttons.map(button => button.getAttribute('aria-current')))
      .toEqual(['true', null, null]);
  });

  it('moves to the middle of the longest stretch of a unit', () => {
    const { buttons, onPositionChange } = renderUnits();
    fireEvent.click(buttons[1]);
    expect(onPositionChange).toHaveBeenLastCalledWith(0.605);
    fireEvent.click(buttons[0]);
    expect(onPositionChange).toHaveBeenLastCalledWith(0.3);
  });
});
