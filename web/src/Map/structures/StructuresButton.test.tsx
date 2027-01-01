import { fireEvent, render, screen } from '@testing-library/react';
import { beforeEach, describe, expect, it, vi } from 'vitest';

const STORAGE_KEY = 'underfoot-structures';

// The store reads what was stored when it loads, so load it anew for each test
async function renderButton(tileLayers: string[]) {
  vi.resetModules();
  const { default: StructuresButton } = await import('./StructuresButton');
  render(<StructuresButton tileLayers={tileLayers} />);
}

function openPanel() {
  fireEvent.click(screen.getByRole('button', { name: 'Structures and legend' }));
}

function checked(name: string) {
  return screen.getByRole<HTMLInputElement>('checkbox', { name }).checked;
}

describe('StructuresButton', () => {
  beforeEach(() => localStorage.clear());

  it('is hidden for packs without structures', async () => {
    await renderButton([]);
    expect(screen.queryByRole('button')).toBeNull();
  });

  it('only offers what the pack has', async () => {
    await renderButton(['faults']);
    openPanel();
    expect(screen.getAllByRole('checkbox')).toHaveLength(1);
  });

  it('starts with faults showing and strike and dip hidden', async () => {
    await renderButton(['faults', 'dips']);
    openPanel();
    expect(checked('Faults and folds')).toBe(true);
    expect(checked('Strike and dip')).toBe(false);
  });

  it('remembers what was showing', async () => {
    await renderButton(['faults', 'dips']);
    openPanel();
    fireEvent.click(screen.getByRole('checkbox', { name: 'Strike and dip' }));
    expect(checked('Strike and dip')).toBe(true);
    expect(JSON.parse(localStorage.getItem(STORAGE_KEY) ?? '')).toEqual({ faults: true, dips: true });
  });

  it('starts with what was showing last time', async () => {
    localStorage.setItem(STORAGE_KEY, JSON.stringify({ faults: false, dips: true }));
    await renderButton(['faults', 'dips']);
    openPanel();
    expect(checked('Faults and folds')).toBe(false);
    expect(checked('Strike and dip')).toBe(true);
  });

  it('ignores stored values it can\'t read', async () => {
    localStorage.setItem(STORAGE_KEY, 'not JSON');
    await renderButton(['faults', 'dips']);
    openPanel();
    expect(checked('Faults and folds')).toBe(true);
  });

  it('has a legend for what the pack has', async () => {
    await renderButton(['faults', 'folds', 'dips', 'contacts']);
    openPanel();
    for (const text of [/^Fault$/, /triangles/, /^Anticline/, /^Syncline/, /^Vertical layers/]) {
      expect(screen.getByText(text)).toBeTruthy();
    }
  });

  it('leaves folds and strike and dip out of the legend for packs without them', async () => {
    await renderButton(['faults', 'contacts']);
    openPanel();
    expect(screen.getByText(/^Fault$/)).toBeTruthy();
    expect(screen.queryByText(/^Anticline/)).toBeNull();
    expect(screen.queryByText(/^Vertical layers/)).toBeNull();
  });

  it('explains strike and dip', async () => {
    await renderButton(['faults', 'dips']);
    openPanel();
    fireEvent.click(screen.getByRole('button', { name: 'About strike and dip' }));
    const dialog = screen.getByRole('dialog', { name: 'Strike and dip' });
    expect(dialog.textContent).toMatch(/Strike is/);
    expect(dialog.textContent).toMatch(/Dip is/);
  });

  it('does not explain strike and dip for packs without it', async () => {
    await renderButton(['faults']);
    openPanel();
    expect(screen.queryByRole('button', { name: 'About strike and dip' })).toBeNull();
  });
});
