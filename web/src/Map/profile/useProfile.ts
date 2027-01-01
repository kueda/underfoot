import { useEffect, useRef, useState } from 'react';

import { addLog } from '../../useAppStore';
import type { ProfileLine } from './line';
import { type Profile, type ProfileSources, readProfile } from './profile';

// Reads the profile of a line, if there is one, each time the line changes.
// Until that's done, this returns the profile of the previous line, so it
// follows along while someone drags the line.
export function useProfile(line: ProfileLine | null, getSources: () => ProfileSources) {
  const [profile, setProfile] = useState<Profile>();
  const getLatestSources = useRef(getSources);
  getLatestSources.current = getSources;
  const readCount = useRef(0);
  // The most recent line whose profile was shown. Older ones can finish later.
  const shownRead = useRef(0);

  useEffect(() => {
    readCount.current += 1;
    const read = readCount.current;
    if (!line) {
      shownRead.current = read;
      setProfile(undefined);
      return;
    }
    async function update(currentLine: ProfileLine) {
      const newProfile = await readProfile(getLatestSources.current(), currentLine);
      if (read < shownRead.current) return;
      shownRead.current = read;
      setProfile(newProfile);
    }
    update(line).catch((error: Error) => {
      addLog(`Failed to read profile: ${error.message}`);
      console.error('Failed to read profile', error);
    });
  }, [line]);

  return profile;
}
