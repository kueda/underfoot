import FormControlLabel from '@mui/material/FormControlLabel';
import Switch from '@mui/material/Switch';

interface Props {
  checked: boolean;
  // Whether there's a way along trails through the points of the profile
  found: boolean;
  onChange: (checked: boolean) => void;
}

// Chooses whether a profile follows trails or is straight
export default function FollowTrailsSwitch({ checked, found, onChange }: Props) {
  return (
    <div className="FollowTrailsSwitch">
      <FormControlLabel
        label="Follow trails"
        slotProps={{ typography: { fontSize: 'small' } }}
        control={(
          <Switch
            size="small"
            checked={checked}
            onChange={event => onChange(event.target.checked)}
          />
        )}
      />
      { checked && !found && <span role="status">None connect A and B</span> }
    </div>
  );
}
