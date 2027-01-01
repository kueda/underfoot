import { Drawer as Vaul } from 'vaul';
import { mapValues } from 'lodash';
import { useEffect, useRef, useState } from 'react';
import IconButton from '@mui/material/IconButton';
import CloseIcon from '@mui/icons-material/Close';
import CloseFullscreenIcon from '@mui/icons-material/CloseFullscreen';
import OpenInFullIcon from '@mui/icons-material/OpenInFull';
import type { Map } from 'maplibre-gl';

import GlossaryProvider from '../../glossary/GlossaryProvider';
import type { RockUnit, UnderfootFeature, WaterFeature } from '../../packs/types';
import FollowTrailsSwitch from '../profile/FollowTrailsSwitch';
import ProfileChart from '../profile/ProfileChart';
import ProfileUnits from '../profile/ProfileUnits';
import ProfileHeader, { type ProfileView } from '../profile/ProfileHeader';
import { unitAt } from '../profile/profile';
import type { Structure } from '../structures/describe';
import type { Citations } from '../types';
import RocksHeader from './RocksHeader';
import RocksBody from './RocksBody';
import WaterHeader from './WaterHeader';
import WaterBody from './WaterBody';
import { profileSheetHeight } from './profileSheetHeight';
import OsmEditLink from './OsmEditLink';
import StructuresBody from './StructuresBody';

interface Props {
  feature?: UnderfootFeature | RockUnit | WaterFeature;
  // Geologic structures near the crosshairs
  structures?: Structure[];
  citations?: Citations;
  mapType: 'rocks' | 'water';
  map?: Map;
  // A profile to show instead of what's under the crosshairs
  profileView?: ProfileView;
}

const CLOSED_HEIGHT = '90px';

// The sheet only stops at the profile position while there is one
type SheetPosition = 'closed' | 'profile' | 'open';
const POSITIONS: SheetPosition[] = ['closed', 'profile', 'open'];

function MapBottomSheet({
  feature,
  structures = [],
  citations = {},
  mapType,
  map,
  profileView,
}: Props) {
  const [position, setPosition] = useState<SheetPosition>('closed');
  const bodyRef = useRef<HTMLDivElement>(null);
  const descRef = useRef<HTMLParagraphElement>(null);

  const hasProfile = profileView !== undefined;
  useEffect(() => {
    setPosition(hasProfile ? 'profile' : 'closed');
  }, [hasProfile]);
  // The height for a profile changes with the size of the window
  const snapPoints: Record<SheetPosition, number | string> = {
    closed: CLOSED_HEIGHT,
    profile: `${profileSheetHeight()}px`,
    open: 1,
  };
  const isOpen = position === 'open';

  // The unit at the spot that's marked on the profile
  const profileUnit = profileView && unitAt(
    profileView.profile,
    profileView.position * profileView.profile.length,
  );
  const profileFeature = profileUnit && profileView.units[profileUnit.id];
  const profileProps = profileView && {
    profile: profileView.profile,
    position: profileView.position,
    onPositionChange: profileView.onPositionChange,
  };

  // If the description is more than twice the height of the body, treat it as
  // scrollable. Allowing scrolling messes up the drag to dismiss
  // interaction, so it should be avoided when we don't have to scroll to
  // show content. A profile has a list of units above the description, so
  // together they often don't fit.
  const scrollable = (hasProfile && isOpen)
    || (descRef?.current?.clientHeight || 0) >= (bodyRef?.current?.clientHeight || 0) / 2;

  // The rocks map also shows the sea from the water tiles
  const isRockUnit = mapType === 'rocks' && !(feature && 'layer' in feature);

  return (
    <GlossaryProvider>
      <Vaul.Root
        open
        snapPoints={POSITIONS
          .filter(name => hasProfile || name !== 'profile')
          .map(name => snapPoints[name])}
        activeSnapPoint={snapPoints[position]}
        setActiveSnapPoint={snapPoint => {
          const newPosition = POSITIONS.find(name => snapPoints[name] === snapPoint);
          if (newPosition) setPosition(newPosition);
        }}
        dismissible={false}
        modal={false}
      >
        <Vaul.Portal>
          <Vaul.Content
            style={{
              position: 'fixed',
              width: '100%',
              height: '100%',
              bottom: 0,
              left: 0,
              right: 0,
              // the rest is gravy
              backgroundColor: 'rgba(255, 255, 255, 0.95)',
              zIndex: 1101,
            }}
          >
            <div className={`MapBottomSheet ${isOpen ? 'open' : ''} ${scrollable ? 'scrollable' : ''}`}>
              <div
                className="MapBottomSheetHeader"
                style={{ height: CLOSED_HEIGHT }}
              >
                <div className="MapBottomSheetHeaderContent">
                  { profileView && <ProfileHeader view={profileView} /> }
                  { !profileView && (isRockUnit
                    ? <RocksHeader feature={feature as RockUnit} structure={structures[0]} />
                    : <WaterHeader feature={feature as WaterFeature} />)}
                </div>
                <div className="MapBottomSheetHeaderActions">
                  <IconButton
                    aria-label="show full feature properties"
                    onClick={() => setPosition(isOpen ? 'closed' : 'open')}
                  >
                    { isOpen
                      ? <CloseFullscreenIcon />
                      : <OpenInFullIcon />}
                  </IconButton>
                  { profileView && (
                    <IconButton aria-label="close profile" onClick={profileView.onClose}>
                      <CloseIcon />
                    </IconButton>
                  )}
                </div>
              </div>
              <div className="MapBottomSheetBody" ref={bodyRef}>
                { profileView && profileProps
                  ? (
                      <>
                        <ProfileChart {...profileProps}>
                          <FollowTrailsSwitch
                            checked={profileView.followTrails}
                            found={profileView.trailFound}
                            onChange={profileView.onFollowTrailsChange}
                          />
                          { profileView.pointCount === 2 && (
                            <span>Tap the line to add a point</span>
                          )}
                        </ProfileChart>
                        <ProfileUnits
                          {...profileProps}
                          titles={mapValues(profileView.units, unit => unit.title)}
                        />
                        { profileFeature && (
                          <RocksBody
                            feature={{
                              ...profileFeature,
                              citation: citations[profileFeature.source],
                            }}
                            descRef={descRef}
                          />
                        )}
                      </>
                    )
                  : (
                      <>
                        <StructuresBody
                          structures={structures}
                          citations={citations}
                          unitSource={feature?.source}
                        />
                        { isRockUnit
                          ? <RocksBody feature={feature as RockUnit} descRef={descRef} />
                          : <WaterBody feature={feature as WaterFeature} />}
                        <OsmEditLink feature={feature} map={map} />
                      </>
                    )}
              </div>
            </div>
          </Vaul.Content>
        </Vaul.Portal>
      </Vaul.Root>
    </GlossaryProvider>
  );
}

export default MapBottomSheet;
