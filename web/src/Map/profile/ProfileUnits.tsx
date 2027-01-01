import { countBy, maxBy } from 'lodash';

import { lithologyColor } from '../mapStyles';
import { withoutAge } from './format';
import { type Profile, distinctUnits, unitAt } from './profile';

interface Props {
  profile: Profile;
  // Titles of units by id
  titles: Record<number, string | undefined>;
  // The spot that's marked, as a fraction of the way along the profile
  position: number;
  onPositionChange: (position: number) => void;
}

// Lists the units along a profile with their numbers on the chart
export default function ProfileUnits({ profile, titles, position, onPositionChange }: Props) {
  const { length, units } = profile;
  const listed = distinctUnits(profile).map(({ id, lithology }) => {
    const title = titles[id] || 'Unknown';
    return { id, lithology, title, shortTitle: withoutAge(title) };
  });
  // Sometimes the age is the only difference
  const shortTitleCounts = countBy(listed, 'shortTitle');
  const marked = unitAt(profile, position * length);

  // Marks the middle of the longest stretch of a unit
  function markUnit(id: number) {
    const longest = maxBy(units.filter(unit => unit.id === id), ({ start, end }) => end - start);
    if (longest) onPositionChange((longest.start + longest.end) / 2 / length);
  }

  return (
    <ol className="ProfileUnits" aria-label="Units along the profile">
      { listed.map(({ id, lithology, title, shortTitle }, i) => (
        <li key={id}>
          <button
            type="button"
            aria-current={id === marked?.id || undefined}
            onClick={() => markUnit(id)}
          >
            <span className="ProfileUnitNumber">{i + 1}</span>
            <span
              className="ProfileUnitColor"
              style={{ backgroundColor: lithologyColor(lithology) }}
            />
            <span>{shortTitleCounts[shortTitle] > 1 ? title : shortTitle}</span>
          </button>
        </li>
      ))}
    </ol>
  );
}
