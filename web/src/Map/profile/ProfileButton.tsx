import Fab from '@mui/material/Fab';
import TerrainIcon from '@mui/icons-material/Terrain';

interface Props {
  // Whether a profile is showing
  active: boolean;
  // Whether StructuresButton is there to stack this above
  aboveStructures: boolean;
  onClick: () => void;
}

// Starts or closes a profile of the terrain and rocks along a line
export default function ProfileButton({ active, aboveStructures, onClick }: Props) {
  return (
    <Fab
      aria-label="Draw a profile"
      aria-pressed={active}
      onClick={onClick}
      style={{
        position: 'absolute',
        right: 15,
        // Stacked above CurrentLocationButton
        bottom: aboveStructures ? 245 : 175,
        backgroundColor: 'white',
        color: active ? '#d32f2f' : undefined,
      }}
    >
      <TerrainIcon />
    </Fab>
  );
}
