import { fireEvent, render, screen } from '@testing-library/react';
import { beforeEach, describe, expect, it, vi } from 'vitest';

import ProfileChart from './ProfileChart';
import type { Profile } from './profile';

const PROFILE: Profile = {
  length: 1000,
  elevations: [100, 150, 200],
  units: [
    { id: 1, lithology: 'shale', start: 0, end: 600 },
    { id: 2, lithology: 'tuff', start: 600, end: 610 },
    { id: 1, lithology: 'shale', start: 610, end: 1000 },
  ],
  faults: [
    { distance: 300, properties: { certainty: 'certain' } },
    { distance: 700, properties: { certainty: 'concealed' } },
  ],
  dips: [],
};
const WIDTH = 540;

function renderChart(profile = PROFILE, onPositionChange = vi.fn()) {
  const { container } = render(
    <ProfileChart
      profile={profile}
      position={0.5}
      onPositionChange={onPositionChange}
    />,
  );
  return { container, onPositionChange, slider: screen.getByRole('slider') };
}

describe('ProfileChart', () => {
  beforeEach(() => {
    // jsdom has no layout
    vi.stubGlobal('ResizeObserver', class {
      observe() {}
      disconnect() {}
    });
    vi.spyOn(Element.prototype, 'clientWidth', 'get').mockReturnValue(WIDTH);
  });

  it('draws the terrain at true scale', () => {
    const { container } = renderChart();
    const points = container.querySelector('.surface')!.getAttribute('points')!
      .split(' ').map(point => point.split(',').map(Number));
    const [start, , end] = points;
    // 100 m up over 1000 m
    expect((start[1] - end[1]) / (end[0] - start[0])).toBeCloseTo(0.1, 2);
  });

  it('numbers units, with the same number each time one appears', () => {
    const { slider } = renderChart();
    const callouts = Array.from(slider.querySelectorAll('.callout'));
    expect(callouts.map(callout => callout.textContent)).toEqual(['1', '2', '1']);
    expect(callouts.map(callout => callout.classList.contains('marked')))
      .toEqual([true, false, true]);
  });

  it('separates neighboring units, which can be the same color', () => {
    const { slider } = renderChart();
    expect(slider.querySelectorAll('.contact')).toHaveLength(2);
  });

  it('draws concealed faults hollow', () => {
    const { slider } = renderChart();
    expect(slider.querySelectorAll('.fault')).toHaveLength(2);
    expect(slider.querySelectorAll('.fault.concealed')).toHaveLength(1);
    expect(screen.getByText('Fault')).toBeTruthy();
    expect(screen.getByText('Concealed fault')).toBeTruthy();
  });

  describe('dips', () => {
    const FLAT = { ...PROFILE, elevations: [100, 100] };

    function ticks(profile: Profile) {
      return Array.from(renderChart(profile).slider.querySelectorAll('.dip')).map(tick => {
        const [x1, y1, x2, y2] = ['x1', 'y1', 'x2', 'y2'].map(name => Number(tick.getAttribute(name)));
        return { x: x1, right: x2 - x1, down: y2 - y1 };
      });
    }

    it('draws them from the surface down the slope of the layers', () => {
      const [toEnd, toStart] = ticks({
        ...FLAT,
        dips: [
          { distance: 200, offset: 0, angle: -Math.PI / 4 },
          { distance: 800, offset: 0, angle: Math.PI / 6 },
        ],
      });
      expect(toEnd.right).toBeGreaterThan(0);
      expect(toEnd.down).toBeCloseTo(toEnd.right);
      expect(toStart.right).toBeLessThan(0);
      expect(toStart.down).toBeCloseTo(-toStart.right * Math.tan(Math.PI / 6));
      expect(screen.getByText('Slope of layers, measured nearby')).toBeTruthy();
    });

    it('draws the other way into a hill that is steeper than the layers', () => {
      const [tick] = ticks({
        ...PROFILE,
        elevations: [500, 0],
        dips: [{ distance: 500, offset: 0, angle: -Math.PI / 18 }],
      });
      expect(tick.right).toBeLessThan(0);
      expect(tick.down).toBeLessThan(0);
    });

    it('only draws the closest to the line where there is not enough room', () => {
      const drawn = ticks({
        ...FLAT,
        dips: [
          { distance: 499, offset: 300, angle: -1 },
          { distance: 500, offset: 100, angle: 1 },
          { distance: 501, offset: 200, angle: -1 },
          { distance: 600, offset: 400, angle: -1 },
        ],
      });
      expect(drawn.map(({ right }) => Math.sign(right))).toEqual([-1, 1]);
    });

    it('does not explain them when there are none', () => {
      renderChart();
      expect(screen.queryByText('Slope of layers, measured nearby')).toBeNull();
    });
  });

  it('only explains the symbols it shows', () => {
    renderChart({ ...PROFILE, faults: [] });
    expect(screen.queryByText('Fault')).toBeNull();
    expect(screen.queryByText('Concealed fault')).toBeNull();
  });

  it('moves along the profile with the pointer, stopping at the ends', () => {
    const { onPositionChange, slider } = renderChart();
    fireEvent.pointerDown(slider, { clientX: WIDTH / 2 });
    expect(onPositionChange).toHaveBeenLastCalledWith(0.5);
    fireEvent.pointerMove(slider, { clientX: WIDTH * 2 });
    expect(onPositionChange).toHaveBeenLastCalledWith(1);
    fireEvent.pointerUp(slider);
    fireEvent.pointerMove(slider, { clientX: 0 });
    expect(onPositionChange).toHaveBeenCalledTimes(2);
  });

  it('moves along the profile with the keyboard', () => {
    const { onPositionChange, slider } = renderChart();
    fireEvent.keyDown(slider, { key: 'ArrowRight' });
    expect(onPositionChange).toHaveBeenLastCalledWith(0.51);
    fireEvent.keyDown(slider, { key: 'ArrowLeft' });
    expect(onPositionChange).toHaveBeenLastCalledWith(0.49);
    fireEvent.keyDown(slider, { key: 'Home' });
    expect(onPositionChange).toHaveBeenLastCalledWith(0);
  });

  it('draws flat ground without elevations', () => {
    const { container } = renderChart({ ...PROFILE, elevations: undefined });
    expect(container.innerHTML).not.toContain('NaN');
  });
});
