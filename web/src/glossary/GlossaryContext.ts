import { createContext } from 'react';

import type { GlossaryEntry } from './types';

// Shows the definition of a glossary entry
const GlossaryContext = createContext<(entry: GlossaryEntry) => void>(() => {});

export default GlossaryContext;
