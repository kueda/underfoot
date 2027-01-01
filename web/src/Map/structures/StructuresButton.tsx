import { useState } from 'react';
import Checkbox from '@mui/material/Checkbox';
import Fab from '@mui/material/Fab';
import FormControlLabel from '@mui/material/FormControlLabel';
import Popover from '@mui/material/Popover';
import LayersIcon from '@mui/icons-material/Layers';

import {
  type StructureGroup,
  useSetStructureVisible,
  useStructureVisibility,
} from '../../useAppStore';
import StrikeAndDipInfo from './StrikeAndDipInfo';
import StructuresLegend from './StructuresLegend';
import { structureGroups } from './styles';

const LABELS: Record<StructureGroup, string> = {
  faults: 'Faults and folds',
  dips: 'Strike and dip',
};

// Layers in the tiles that each group shows
const GROUP_LAYERS: Record<StructureGroup, string[]> = {
  faults: ['faults', 'folds'],
  dips: ['dips'],
};

interface Props {
  // Layers in the current pack's structure tiles
  tileLayers: string[];
}

// Opens a panel for showing and hiding geologic structures on the rocks map,
// with a legend of their symbols
export default function StructuresButton({ tileLayers }: Props) {
  const [anchor, setAnchor] = useState<HTMLElement | null>(null);
  const visible = useStructureVisibility();
  const setVisible = useSetStructureVisible();
  const groups = structureGroups(tileLayers);
  if (groups.length === 0) return null;
  return (
    <>
      <Fab
        aria-label="Structures and legend"
        aria-haspopup="dialog"
        aria-expanded={anchor !== null}
        onClick={e => setAnchor(e.currentTarget)}
        style={{
          position: 'absolute',
          right: 15,
          // Stacked above CurrentLocationButton
          bottom: 175,
          backgroundColor: 'white',
        }}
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
            'aria-label': 'Structures and legend',
            'className': 'StructuresPanel',
          },
        }}
      >
        {groups.map(group => (
          <section key={group}>
            <FormControlLabel
              label={LABELS[group]}
              control={(
                <Checkbox
                  checked={visible[group]}
                  onChange={e => setVisible(group, e.target.checked)}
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
        <p>Move the crosshairs over a symbol to learn more about it.</p>
      </Popover>
    </>
  );
}
