function format(value: number) {
  return value.toLocaleString(undefined, { maximumFractionDigits: 1 });
}

export function formatDistance(meters: number) {
  return meters < 1000 ? `${Math.round(meters)} m` : `${format(meters / 1000)} km`;
}

// Like "1.2 of 2.5 km"
export function formatProgress(meters: number, totalMeters: number) {
  const total = formatDistance(totalMeters);
  const soFar = total.endsWith('km') ? format(meters / 1000) : Math.round(meters);
  return `${soFar} of ${total}`;
}

// Most titles of units end with their age. Some end with the year of a
// publication instead, which stays.
export function withoutAge(title: string) {
  return title.replace(/\s*\((?!\d+\))[^()]*\)$/, '');
}
