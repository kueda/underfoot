import { type ReactNode, useCallback, useState } from 'react';
import Button from '@mui/material/Button';
import Dialog from '@mui/material/Dialog';
import DialogActions from '@mui/material/DialogActions';
import DialogContent from '@mui/material/DialogContent';
import DialogTitle from '@mui/material/DialogTitle';
import { upperFirst } from 'lodash';

import GlossaryContext from './GlossaryContext';
import GlossaryText from './GlossaryText';
import type { GlossaryEntry } from './types';

// Shows definitions of the terms in any GlossaryText within it. The definition stays open if the
// text it came from goes away, e.g. when the map moves to another rock unit.
export default function GlossaryProvider({ children }: { children: ReactNode }) {
  // The entry on display, after the ones whose definitions led to it. Stays set while the dialog
  // closes so its content doesn't disappear first.
  const [trail, setTrail] = useState<GlossaryEntry[]>([]);
  const [open, setOpen] = useState(false);
  const entry = trail.at(-1);

  const define = useCallback((selected: GlossaryEntry) => {
    setTrail([selected]);
    setOpen(true);
  }, []);
  const follow = useCallback((selected: GlossaryEntry) => {
    setTrail(previous => [...previous, selected]);
  }, []);

  return (
    <>
      <GlossaryContext.Provider value={define}>{children}</GlossaryContext.Provider>
      { entry && (
        <Dialog
          open={open}
          onClose={() => setOpen(false)}
          maxWidth="xs"
          aria-labelledby="glossary-term"
        >
          <DialogTitle id="glossary-term">{upperFirst(entry.term)}</DialogTitle>
          <DialogContent>
            <GlossaryContext.Provider value={follow}>
              <GlossaryText text={entry.definition} defines={entry} />
            </GlossaryContext.Provider>
          </DialogContent>
          <DialogActions>
            { trail.length > 1 && (
              <Button onClick={() => setTrail(trail.slice(0, -1))}>Back</Button>
            ) }
            { entry.source && (
              <Button href={entry.source} target="_blank" rel="noreferrer">
                Wikipedia
              </Button>
            ) }
            <Button onClick={() => setOpen(false)}>Close</Button>
          </DialogActions>
        </Dialog>
      ) }
    </>
  );
}
