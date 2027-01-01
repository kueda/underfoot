import { structureTitle } from '../structures/describe';
import type { UnderfootFeatures } from '../types';
import { formatProgress } from './format';
import { type Profile, elevationAt, faultNear, unitAt } from './profile';

export interface ProfileView {
  profile: Profile;
  units: UnderfootFeatures;
  // The spot that's marked, as a fraction of the way along the profile
  position: number;
  onPositionChange: (position: number) => void;
  // How many points it was drawn through, including its ends
  pointCount: number;
  // Whether it's supposed to follow trails, and whether it found a way to
  followTrails: boolean;
  trailFound: boolean;
  onFollowTrailsChange: (followTrails: boolean) => void;
  onClose: () => void;
}

// How close to a fault to be to show what it is, as a fraction of the profile
const FAULT_DISTANCE = 0.015;

// Header for a profile in MapBottomSheet, describing the spot that's marked
export default function ProfileHeader({ view }: { view: ProfileView }) {
  const { profile, units, position } = view;
  const distance = position * profile.length;
  const unit = unitAt(profile, distance);
  const elevation = elevationAt(profile, distance);
  const fault = faultNear(profile, distance, FAULT_DISTANCE * profile.length);
  return (
    <>
      <h3>{(unit && units[unit.id]?.title) || 'Unknown'}</h3>
      <div className={`MapBottomSheetHeaderPreview ${fault ? 'with-structure' : ''}`}>
        <div>
          <label>Elevation</label>
          {elevation === undefined ? 'Unknown' : `${Math.round(elevation)} m`}
        </div>
        <div>
          <label>Distance</label>
          {formatProgress(distance, profile.length)}
        </div>
        { fault && (
          <div>
            <label>Structure</label>
            {structureTitle({ layer: 'faults', properties: fault.properties })}
          </div>
        ) }
      </div>
    </>
  );
}
