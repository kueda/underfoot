import { useMemo, useState } from 'react';
import Button from '@mui/material/Button';
import Dialog from '@mui/material/Dialog';
import DialogActions from '@mui/material/DialogActions';
import DialogContent from '@mui/material/DialogContent';
import DialogTitle from '@mui/material/DialogTitle';
import { upperFirst } from 'lodash';

import glossary from './glossary';
import splitByTerms from './splitByTerms';
import type { GlossaryEntry } from './types';

// Text with a button for each glossary term in it, except the one it defines
function LinkedText({ text, defines, onSelect }: {
  text: string;
  defines?: GlossaryEntry;
  onSelect: (entry: GlossaryEntry) => void;
}) {
  const parts = useMemo(() => splitByTerms(text, glossary), [text]);
  return parts.map(({ text: partText, entry }, i) => (
    entry && entry !== defines
      ? (
          <button
            key={i}
            type="button"
            className="GlossaryTerm"
            onClick={() => onSelect(entry)}
          >
            {partText}
          </button>
        )
      : partText
  ));
}

// Text with buttons that show the definitions of the glossary terms in it
export default function GlossaryText({ text }: { text: string }) {
  // The entry on display, after the ones whose definitions led to it. Stays set while the dialog
  // closes so its content doesn't disappear first.
  const [trail, setTrail] = useState<GlossaryEntry[]>([]);
  const [open, setOpen] = useState(false);
  const entry = trail.at(-1);

  return (
    <>
      <LinkedText
        text={text}
        onSelect={selected => {
          setTrail([selected]);
          setOpen(true);
        }}
      />
      { entry && (
        <Dialog
          open={open}
          onClose={() => setOpen(false)}
          maxWidth="xs"
          aria-labelledby="glossary-term"
        >
          <DialogTitle id="glossary-term">{upperFirst(entry.term)}</DialogTitle>
          <DialogContent>
            <LinkedText
              text={entry.definition}
              defines={entry}
              onSelect={selected => setTrail([...trail, selected])}
            />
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
