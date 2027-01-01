import { renderHook, waitFor } from '@testing-library/react';
import { describe, expect, it } from 'vitest';

import { tileSource } from '../../test/vectorTiles';
import { type LngLat, type ProfileLine, pointAlong } from './line';
import { useTrail } from './useTrail';

const TRAIL: LngLat[] = [[-122.2, 37.8], [-122.19, 37.805], [-122.18, 37.8]];
const ENDS: ProfileLine = [TRAIL[0], TRAIL[2]];

function renderTrail(source: ReturnType<typeof tileSource>) {
  const initialProps: { line: ProfileLine | null } = { line: ENDS };
  return renderHook(({ line }: typeof initialProps) => useTrail(line, () => source), {
    initialProps,
  });
}

describe('useTrail', () => {
  it('finds a trail until there is no line, without reading tiles again', async () => {
    const source = tileSource({
      underfoot_ways: [{ type: 'line', points: TRAIL, properties: { id: 1, highway: 'path' } }],
    }, 13);
    const { result, rerender } = renderTrail(source);
    expect(result.current).toBeUndefined();
    await waitFor(() => expect(result.current?.line).toHaveLength(3));
    const readCount = source.getZxy.mock.calls.length;
    rerender({ line: [TRAIL[0], pointAlong(TRAIL, 0.25)] });
    await waitFor(() => expect(result.current?.line).toHaveLength(2));
    expect(source.getZxy).toHaveBeenCalledTimes(readCount);
    rerender({ line: null });
    expect(result.current).toBeUndefined();
  });

  it('is null when there is no trail', async () => {
    const { result } = renderTrail(tileSource({}, 13));
    await waitFor(() => expect(result.current).toBeNull());
  });
});
