import { useState } from 'react';
import Button from '@mui/material/Button';
import Dialog from '@mui/material/Dialog';
import DialogActions from '@mui/material/DialogActions';
import DialogContent from '@mui/material/DialogContent';
import DialogTitle from '@mui/material/DialogTitle';
import IconButton from '@mui/material/IconButton';
import InfoOutlinedIcon from '@mui/icons-material/InfoOutlined';

import StructureSymbol from './StructureSymbol';

const EXAMPLE = { layer: 'dips', properties: { strike: 0, dip: 30 } };

// A button that opens an explanation of strike and dip and how the symbols
// show them
export default function StrikeAndDipInfo() {
  const [open, setOpen] = useState(false);
  return (
    <>
      <IconButton aria-label="About strike and dip" size="small" onClick={() => setOpen(true)}>
        <InfoOutlinedIcon fontSize="small" />
      </IconButton>
      <Dialog
        open={open}
        onClose={() => setOpen(false)}
        maxWidth="xs"
        aria-labelledby="strike-and-dip-title"
      >
        <DialogTitle id="strike-and-dip-title">Strike and dip</DialogTitle>
        <DialogContent className="StrikeAndDipInfo">
          <p>Strike and dip describe how a layer of rock is tilted.</p>
          <p>
            <strong>Strike</strong>
            {' is the compass direction of a level line along the layer. The symbol is rotated so its long line runs in that direction.'}
          </p>
          <p>
            <strong>Dip</strong>
            {' is how the layer slopes, at a right angle to strike. The short line points in the direction the layer descends, and the number is the angle of descent in degrees from horizontal. Zoom in to see numbers. Horizontal and vertical layers don\'t have one.'}
          </p>
          <h4>Example</h4>
          <p className="example">
            {/* The short line points right, so this puts the number at the end of it */}
            <span>
              <StructureSymbol structure={EXAMPLE} />
              {EXAMPLE.properties.dip}
            </span>
            This layer runs north to south and descends to the east at 30°.
          </p>
        </DialogContent>
        <DialogActions>
          <Button onClick={() => setOpen(false)}>Close</Button>
        </DialogActions>
      </Dialog>
    </>
  );
}
