import { useState } from 'react';
import Checkbox from '@mui/material/Checkbox';
import Fab from '@mui/material/Fab';
import ListItemText from '@mui/material/ListItemText';
import Menu from '@mui/material/Menu';
import MenuItem from '@mui/material/MenuItem';
import LayersIcon from '@mui/icons-material/Layers';

import {
  type StructureGroup,
  useSetStructureVisible,
  useStructureVisibility,
} from '../../useAppStore';

const LABELS: Record<StructureGroup, string> = {
  faults: 'Faults and folds',
  dips: 'Strike and dip',
};

interface Props {
  // The kinds of structures in the current pack
  groups: StructureGroup[];
}

// Opens a menu for showing and hiding geologic structures on the rocks map
export default function StructuresButton({ groups }: Props) {
  const [anchor, setAnchor] = useState<HTMLElement | null>(null);
  const visible = useStructureVisibility();
  const setVisible = useSetStructureVisible();
  if (groups.length === 0) return null;
  return (
    <>
      <Fab
        aria-label="Show or hide structures"
        aria-haspopup="menu"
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
      <Menu
        anchorEl={anchor}
        open={anchor !== null}
        onClose={() => setAnchor(null)}
        anchorOrigin={{ vertical: 'top', horizontal: 'left' }}
        transformOrigin={{ vertical: 'bottom', horizontal: 'right' }}
      >
        {groups.map(group => (
          <MenuItem
            key={group}
            role="menuitemcheckbox"
            aria-checked={visible[group]}
            dense
            onClick={() => setVisible(group, !visible[group])}
          >
            <Checkbox
              checked={visible[group]}
              disableRipple
              edge="start"
              size="small"
              tabIndex={-1}
              inputProps={{ 'aria-hidden': true }}
            />
            <ListItemText primary={LABELS[group]} />
          </MenuItem>
        ))}
      </Menu>
    </>
  );
}
