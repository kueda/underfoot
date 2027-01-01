// How tall the bottom sheet is when it opens to show a profile, in pixels,
// which leaves room to see the line on the map
export function profileSheetHeight() {
  return Math.round(Math.min(360, window.innerHeight * 0.6));
}
