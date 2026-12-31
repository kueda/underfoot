import { fireEvent, render, screen } from '@testing-library/react';
import { beforeEach, describe, expect, it, vi } from 'vitest';

const STORAGE_KEY = 'underfoot-structures';

// The store reads what was stored when it loads, so load it anew for each test
async function renderButton(groups: ('faults' | 'dips')[]) {
  vi.resetModules();
  const { default: StructuresButton } = await import('./StructuresButton');
  render(<StructuresButton groups={groups} />);
}

function openMenu() {
  fireEvent.click(screen.getByRole('button', { name: 'Show or hide structures' }));
}

function checked(name: string) {
  return screen.getByRole('menuitemcheckbox', { name }).getAttribute('aria-checked');
}

describe('StructuresButton', () => {
  beforeEach(() => localStorage.clear());

  it('is hidden for packs without structures', async () => {
    await renderButton([]);
    expect(screen.queryByRole('button')).toBeNull();
  });

  it('only offers what the pack has', async () => {
    await renderButton(['faults']);
    openMenu();
    expect(screen.getAllByRole('menuitemcheckbox')).toHaveLength(1);
  });

  it('starts with faults showing and strike and dip hidden', async () => {
    await renderButton(['faults', 'dips']);
    openMenu();
    expect(checked('Faults and folds')).toBe('true');
    expect(checked('Strike and dip')).toBe('false');
  });

  it('remembers what was showing', async () => {
    await renderButton(['faults', 'dips']);
    openMenu();
    fireEvent.click(screen.getByRole('menuitemcheckbox', { name: 'Strike and dip' }));
    expect(checked('Strike and dip')).toBe('true');
    expect(JSON.parse(localStorage.getItem(STORAGE_KEY) ?? '')).toEqual({ faults: true, dips: true });
  });

  it('starts with what was showing last time', async () => {
    localStorage.setItem(STORAGE_KEY, JSON.stringify({ faults: false, dips: true }));
    await renderButton(['faults', 'dips']);
    openMenu();
    expect(checked('Faults and folds')).toBe('false');
    expect(checked('Strike and dip')).toBe('true');
  });

  it('ignores stored values it can\'t read', async () => {
    localStorage.setItem(STORAGE_KEY, 'not JSON');
    await renderButton(['faults', 'dips']);
    openMenu();
    expect(checked('Faults and folds')).toBe('true');
  });
});
