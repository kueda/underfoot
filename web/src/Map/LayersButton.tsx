import { useState } from 'react';
import Checkbox from '@mui/material/Checkbox';
import Fab from '@mui/material/Fab';
import FormControlLabel from '@mui/material/FormControlLabel';
import Popover from '@mui/material/Popover';
import LayersIcon from '@mui/icons-material/Layers';

import {
  type RoadGroup,
  type StructureGroup,
  type useMapType,
  useRoadVisibility,
  useSetRoadVisible,
  useSetStructureVisible,
  useStructureVisibility,
} from '../useAppStore';
import RoadSymbol from './RoadSymbol';
import StrikeAndDipInfo from './structures/StrikeAndDipInfo';
import StructuresLegend from './structures/StructuresLegend';
import { structureGroups } from './structures/styles';

const ROAD_LABELS: Record<RoadGroup, string> = {
  highways: 'Major highways',
  roads: 'Other roads and bike paths',
  trails: 'Trails',
};

const STRUCTURE_LABELS: Record<StructureGroup, string> = {
  faults: 'Faults and folds',
  dips: 'Strike and dip',
};

// Layers in the tiles that each group shows
const GROUP_LAYERS: Record<StructureGroup, string[]> = {
  faults: ['faults', 'folds'],
  dips: ['dips'],
};

interface Props {
  mapType: ReturnType<typeof useMapType>;
  // Layers in the current pack's structure tiles
  tileLayers: string[];
}

// Opens a panel for showing and hiding roads, and geologic structures on the
// rocks map, with a legend of their symbols
export default function LayersButton({ mapType, tileLayers }: Props) {
  const [anchor, setAnchor] = useState<HTMLElement | null>(null);
  const visibleStructures = useStructureVisibility();
  const setStructureVisible = useSetStructureVisible();
  const visibleRoads = useRoadVisibility();
  const setRoadVisible = useSetRoadVisible();
  const groups = structureGroups(tileLayers);
  return (
    <>
      <Fab
        aria-label="Layers and legend"
        aria-haspopup="dialog"
        aria-expanded={anchor !== null}
        onClick={e => setAnchor(e.currentTarget)}
        style={{ backgroundColor: 'white' }}
      >
        <LayersIcon />
      </Fab>
      <Popover
        anchorEl={anchor}
        open={anchor !== null}
        onClose={() => setAnchor(null)}
        anchorOrigin={{ vertical: 'bottom', horizontal: 'left' }}
        transformOrigin={{ vertical: 'bottom', horizontal: 'right' }}
        slotProps={{
          paper: {
            'role': 'dialog',
            'aria-label': 'Layers and legend',
            'className': 'LayersPanel',
          },
        }}
      >
        {groups.map(group => (
          <section key={group}>
            <FormControlLabel
              label={STRUCTURE_LABELS[group]}
              control={(
                <Checkbox
                  checked={visibleStructures[group]}
                  onChange={e => setStructureVisible(group, e.target.checked)}
                  size="small"
                />
              )}
            />
            { group === 'dips' && <StrikeAndDipInfo /> }
            {GROUP_LAYERS[group].filter(layer => tileLayers.includes(layer)).map(layer => (
              <StructuresLegend key={layer} layer={layer} />
            ))}
          </section>
        ))}
        { groups.length > 0 && (
          <p>Move the crosshairs over a symbol to learn more about it.</p>
        ) }
        <section>
          {(Object.keys(ROAD_LABELS) as RoadGroup[]).map(group => (
            <div key={group} className="LayersPanelRoads">
              <FormControlLabel
                label={ROAD_LABELS[group]}
                control={(
                  <Checkbox
                    checked={visibleRoads[group]}
                    onChange={e => setRoadVisible(group, e.target.checked)}
                    size="small"
                  />
                )}
              />
              <RoadSymbol group={group} mapType={mapType} />
            </div>
          ))}
        </section>
      </Popover>
    </>
  );
}
