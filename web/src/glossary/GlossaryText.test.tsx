import { fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import { describe, expect, it } from 'vitest';

import GlossaryText from './GlossaryText';
import glossary from './glossary';

describe('GlossaryText', () => {
  it('shows the definition of a term when you tap it', async () => {
    const { container } = render(<GlossaryText text="Brown tuffaceous stuff" />);
    expect(container.textContent).toBe('Brown tuffaceous stuff');
    expect(screen.queryByRole('dialog')).toBeNull();

    fireEvent.click(screen.getByRole('button', { name: 'tuffaceous' }));
    const tuff = glossary.find(({ term }) => term === 'tuff');
    const dialog = screen.getByRole('dialog', { name: 'Tuff' });
    expect(dialog.textContent).toContain(tuff?.definition);
    expect(screen.getByRole('link', { name: 'Wikipedia' }).getAttribute('href'))
      .toBe(tuff?.source);

    fireEvent.click(screen.getByRole('button', { name: 'Close' }));
    await waitFor(() => expect(screen.queryByRole('dialog')).toBeNull());
  });

  it('links terms in definitions to their own definitions, and goes back', () => {
    render(<GlossaryText text="Brown arkose" />);
    fireEvent.click(screen.getByRole('button', { name: 'arkose' }));
    const arkose = screen.getByRole('dialog', { name: 'Arkose' });
    expect(within(arkose).queryByRole('button', { name: 'Back' })).toBeNull();

    fireEvent.click(within(arkose).getByRole('button', { name: 'feldspar' }));
    const feldspar = screen.getByRole('dialog', { name: 'Feldspar' });
    expect(screen.queryByRole('dialog', { name: 'Arkose' })).toBeNull();

    fireEvent.click(within(feldspar).getByRole('button', { name: 'Back' }));
    expect(screen.getByRole('dialog', { name: 'Arkose' })).toBeTruthy();
    expect(screen.queryByRole('button', { name: 'Back' })).toBeNull();
  });

  it('does not link a term in its own definition', () => {
    render(<GlossaryText text="Thin beds" />);
    fireEvent.click(screen.getByRole('button', { name: 'beds' }));
    const dialog = screen.getByRole('dialog', { name: 'Bedding' });
    expect(dialog.textContent).toContain('A bed is');
    expect(within(dialog).queryByRole('button', { name: 'bed' })).toBeNull();
  });

  it('does not link to Wikipedia when there is no article about the term', () => {
    render(<GlossaryText text="Brown, massive" />);
    fireEvent.click(screen.getByRole('button', { name: 'massive' }));
    expect(screen.getByRole('dialog', { name: 'Massive' })).toBeTruthy();
    expect(screen.queryByRole('link')).toBeNull();
  });

  it('shows text without terms as it is', () => {
    const { container } = render(<GlossaryText text="Unknown" />);
    expect(container.textContent).toBe('Unknown');
    expect(screen.queryByRole('button')).toBeNull();
  });
});
