import { startCase } from 'lodash';

import GlossaryText from '../../glossary/GlossaryText';
import { RockUnit } from '../../packs/types';
import { type Structure, structureTitle } from '../structures/describe';
import StructureSymbol from '../structures/StructureSymbol';
import { humanizeAge } from './util';

// Header for rock unit in MapBottomSheet
export default function RocksHeader({ feature, structure }: {
  feature?: RockUnit;
  // A fault, fold, or measurement near the crosshairs
  structure?: Structure;
}) {
  return (
    <>
      <h3>
        {feature?.title || 'Unknown'}
      </h3>
      <div className={`MapBottomSheetHeaderPreview ${structure ? 'with-structure' : ''}`}>
        <div>
          <label>Lithology</label>
          <GlossaryText text={startCase(feature?.lithology || 'Unknown')} />
        </div>
        <div>
          <label>Age</label>
          {feature?.est_age ? humanizeAge(feature.est_age) : 'Unknown'}
        </div>
        { structure && (
          <div>
            <label>Structure</label>
            <StructureSymbol structure={structure} />
            {structureTitle(structure)}
          </div>
        ) }
      </div>
    </>
  );
}
