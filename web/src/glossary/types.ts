export interface GlossaryEntry {
  term: string;
  // Other words and phrases that mean the term. Plurals that just add an s don't need to be here.
  variants?: string[];
  definition: string;
  // The Wikipedia article to read for more. Missing if there isn't a good one.
  source?: string;
}
