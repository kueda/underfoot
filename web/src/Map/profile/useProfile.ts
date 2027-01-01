import type { ProfileLine } from './line';
import { type ProfileSources, readProfile } from './profile';
import { useLatest } from './useLatest';

// Reads the profile of a line, if there is one, each time the line changes
export function useProfile(line: ProfileLine | null, getSources: () => ProfileSources) {
  return useLatest(line, async newLine => readProfile(getSources(), newLine), 'profile');
}
