import { act, renderHook, waitFor } from '@testing-library/react';
import { describe, expect, it, vi } from 'vitest';

import { tileSource } from '../../test/vectorTiles';
import { type ProfileLine, lineAround, lineLength } from './line';
import { useProfile } from './useProfile';

const LINE = lineAround([-122.2, 37.8], 1000);
const LONGER_LINE = lineAround([-122.2, 37.8], 2000);

function renderProfile(rocks: ReturnType<typeof tileSource>) {
  const contours = tileSource({}, 12);
  const initialProps: { line: ProfileLine | null } = { line: LINE };
  return renderHook(
    ({ line }: typeof initialProps) => useProfile(line, () => ({ contours, rocks })),
    { initialProps },
  );
}

describe('useProfile', () => {
  it('reads the profile of a line until there is no line', async () => {
    const { result, rerender } = renderProfile(tileSource({}));
    await waitFor(() => expect(result.current?.length).toBeCloseTo(lineLength(LINE)));
    rerender({ line: null });
    expect(result.current).toBeUndefined();
  });

  it('does not go back to an older line that took longer to read', async () => {
    const rocks = tileSource({});
    let finishFirst = () => {};
    rocks.getHeader.mockImplementationOnce(() => new Promise(resolve => {
      finishFirst = () => resolve({ maxZoom: 14 });
    }));
    const { result, rerender } = renderProfile(rocks);
    rerender({ line: LONGER_LINE });
    await waitFor(() => expect(result.current?.length).toBeCloseTo(lineLength(LONGER_LINE)));
    await act(async () => {
      finishFirst();
      await new Promise(resolve => {
        setTimeout(resolve, 20);
      });
    });
    expect(result.current?.length).toBeCloseTo(lineLength(LONGER_LINE));
  });

  it('stays closed when a read finishes after closing', async () => {
    const { result, rerender } = renderProfile(tileSource({}));
    rerender({ line: null });
    await act(() => new Promise(resolve => {
      setTimeout(resolve, 20);
    }));
    expect(result.current).toBeUndefined();
  });

  it('logs when the tiles cannot be read', async () => {
    const error = vi.spyOn(console, 'error').mockImplementation(() => {});
    const rocks = tileSource({});
    rocks.getHeader.mockRejectedValueOnce(new Error('Bad file'));
    const { result } = renderProfile(rocks);
    await waitFor(() => expect(error).toHaveBeenCalled());
    expect(result.current).toBeUndefined();
  });
});
