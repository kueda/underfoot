import { type MouseEvent, type PointerEvent, useContext, useMemo, useRef } from 'react';

import glossary from './glossary';
import GlossaryContext from './GlossaryContext';
import splitByTerms from './splitByTerms';
import type { GlossaryEntry } from './types';

// How many pixels the pointer can move during a click before it counts as a drag
const DRAG_DISTANCE = 10;

// Text with a button for each glossary term in it that shows the term's definition. If the text
// is itself a definition, `defines` is the entry it belongs to, which it won't link to. Has to be
// in a GlossaryProvider, which shows the definitions.
export default function GlossaryText({ text, defines }: {
  text: string;
  defines?: GlossaryEntry;
}) {
  const showDefinition = useContext(GlossaryContext);
  const parts = useMemo(() => splitByTerms(text, glossary), [text]);
  const pointerStart = useRef<{ x: number; y: number }>();

  const onPointerDown = ({ clientX, clientY }: PointerEvent) => {
    pointerStart.current = { x: clientX, y: clientY };
  };
  // Dragging the bottom sheet by a term ends with a click on the term, even though the pointer
  // is somewhere else by then. Clicks from the keyboard have a detail of 0 and no position.
  const isDrag = ({ clientX, clientY, detail }: MouseEvent) => {
    const start = pointerStart.current;
    pointerStart.current = undefined;
    if (!start || detail === 0) return false;
    return Math.hypot(clientX - start.x, clientY - start.y) > DRAG_DISTANCE;
  };

  return parts.map(({ text: partText, entry }, i) => (
    entry && entry !== defines
      ? (
          <button
            key={i}
            type="button"
            className="GlossaryTerm"
            onPointerDown={onPointerDown}
            onClick={event => {
              if (!isDrag(event)) showDefinition(entry);
            }}
          >
            {partText}
          </button>
        )
      : partText
  ));
}
