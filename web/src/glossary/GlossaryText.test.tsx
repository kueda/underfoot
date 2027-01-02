import { fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import { describe, expect, it } from 'vitest';

import GlossaryProvider from './GlossaryProvider';
import GlossaryText from './GlossaryText';
import glossary from './glossary';

function renderText(text: string) {
  return render(<GlossaryProvider><GlossaryText text={text} /></GlossaryProvider>);
}

describe('GlossaryText', () => {
  it('shows the definition of a term when you tap it', async () => {
    const { container } = renderText('Brown tuffaceous stuff');
    expect(container.textContent).toBe('Brown tuffaceous stuff');
    expect(screen.queryByRole('dialog')).toBeNull();

    fireEvent.click(screen.getByRole('button', { name: 'tuffaceous' }));
    const tuff = glossary.find(({ term }) => term === 'tuff');
    const dialog = screen.getByRole('dialog', { name: 'Tuff' });
    expect(dialog.textContent).toContain(tuff?.definition);
    expect(dialog.textContent).toContain('May include text adapted from the Wikipedia article');
    expect(screen.getByRole('link', { name: 'Tuff' }).getAttribute('href')).toBe(tuff?.source);
    expect(screen.getByRole('link', { name: 'CC BY-SA 4.0' }).getAttribute('href'))
      .toBe('https://creativecommons.org/licenses/by-sa/4.0/');

    fireEvent.click(screen.getByRole('button', { name: 'Close' }));
    await waitFor(() => expect(screen.queryByRole('dialog')).toBeNull());
  });

  it('links terms in definitions to their own definitions, and goes back', () => {
    renderText('Brown arkose');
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
    renderText('Thin beds');
    fireEvent.click(screen.getByRole('button', { name: 'beds' }));
    const dialog = screen.getByRole('dialog', { name: 'Bedding' });
    expect(dialog.textContent).toContain('A bed is');
    expect(within(dialog).queryByRole('button', { name: 'bed' })).toBeNull();
  });

  it('credits the Wikipedia article by its title, even if that is not the term', () => {
    renderText('Brown melange with thin beds');
    fireEvent.click(screen.getByRole('button', { name: 'melange' }));
    expect(screen.getByRole('link', { name: 'Mélange' })).toBeTruthy();

    fireEvent.click(screen.getByRole('button', { name: 'beds', hidden: true }));
    expect(screen.getByRole('link', { name: 'Bed (geology)' })).toBeTruthy();
  });

  it('does not credit Wikipedia when there is no article about the term', () => {
    renderText('Brown, massive');
    fireEvent.click(screen.getByRole('button', { name: 'massive' }));
    expect(screen.getByRole('dialog', { name: 'Massive' }).textContent).not.toContain('Wikipedia');
    expect(screen.queryByRole('link')).toBeNull();
  });

  it('ignores the click at the end of a drag', () => {
    renderText('Brown arkose');
    const arkose = screen.getByRole('button', { name: 'arkose' });
    fireEvent.pointerDown(arkose, { clientX: 50, clientY: 600 });
    fireEvent.click(arkose, { clientX: 50, clientY: 200, detail: 1 });
    expect(screen.queryByRole('dialog')).toBeNull();

    // Clicks from the keyboard have no position, so they don't look like the end of a drag
    fireEvent.pointerDown(arkose, { clientX: 50, clientY: 600 });
    fireEvent.click(arkose, { clientX: 0, clientY: 0, detail: 0 });
    expect(screen.getByRole('dialog', { name: 'Arkose' })).toBeTruthy();
  });

  it('allows clicks without a pointer press, e.g. from assistive technology', () => {
    renderText('Brown arkose');
    fireEvent.click(
      screen.getByRole('button', { name: 'arkose' }),
      { clientX: 50, clientY: 600, detail: 1 },
    );
    expect(screen.getByRole('dialog', { name: 'Arkose' })).toBeTruthy();
  });

  it('allows for a little movement during a click', () => {
    renderText('Brown arkose');
    const arkose = screen.getByRole('button', { name: 'arkose' });
    fireEvent.pointerDown(arkose, { clientX: 50, clientY: 600 });
    fireEvent.click(arkose, { clientX: 52, clientY: 597, detail: 1 });
    expect(screen.getByRole('dialog', { name: 'Arkose' })).toBeTruthy();
  });

  it('shows text without terms as it is', () => {
    const { container } = renderText('Unknown');
    expect(container.textContent).toBe('Unknown');
    expect(screen.queryByRole('button')).toBeNull();
  });
});
