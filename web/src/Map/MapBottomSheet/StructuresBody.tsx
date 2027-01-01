import autolinker from 'autolinker';

import { type Structure, structureDescription, structureTitle } from '../structures/describe';
import StructureSymbol from '../structures/StructureSymbol';
import type { Citations } from '../types';

// Explains the geologic structures near the crosshairs
export default function StructuresBody({ structures, citations, unitSource }: {
  structures: Structure[];
  citations: Citations;
  // Source of the rock unit, which has its own citation in the bottom sheet
  unitSource?: string;
}) {
  return (
    <>
      {structures.map(structure => {
        const source = String(structure.properties.source);
        return (
          <section key={structure.layer}>
            <h3>
              <StructureSymbol structure={structure} />
              {structureTitle(structure)}
            </h3>
            <p>{structureDescription(structure)}</p>
            { source !== unitSource && (
              <small
                dangerouslySetInnerHTML={{
                  __html: citations[source] ? autolinker.link(citations[source]) : source,
                }}
              />
            ) }
          </section>
        );
      })}
    </>
  );
}
