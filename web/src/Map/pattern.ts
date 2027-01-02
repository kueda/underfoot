import iceDotsTemplate from './ice-dots.svg?raw';
import marshTuftsTemplate from './marsh-tufts.svg?raw';
import questionMarksTemplate from './question-marks.svg?raw';
import anticlineTemplate from './structures/anticline.svg?raw';
import dipHorizontalTemplate from './structures/dip-horizontal.svg?raw';
import dipOverturnedTemplate from './structures/dip-overturned.svg?raw';
import dipVerticalTemplate from './structures/dip-vertical.svg?raw';
import dipTemplate from './structures/dip.svg?raw';
import faultToothTemplate from './structures/fault-tooth.svg?raw';
import synclineTemplate from './structures/syncline.svg?raw';

// The SVGs are drawn at twice their size in CSS pixels, so patterns and symbols
// stay crisp on high density screens
export const PATTERN_PIXEL_RATIO = 2;

const TEMPLATES = {
  'ice-dots': iceDotsTemplate,
  'marsh-tufts': marshTuftsTemplate,
  'question-marks': questionMarksTemplate,
  'anticline': anticlineTemplate,
  'dip': dipTemplate,
  'dip-horizontal': dipHorizontalTemplate,
  'dip-overturned': dipOverturnedTemplate,
  'dip-vertical': dipVerticalTemplate,
  'fault-tooth': faultToothTemplate,
  'syncline': synclineTemplate,
};

export type PatternShape = keyof typeof TEMPLATES;

// A pattern's SVG drawn in a color
export function patternSvg(shape: PatternShape, color: string): string {
  return TEMPLATES[shape].replace(/currentColor/g, color);
}

// The same as a URL for an image
export function patternUrl(shape: PatternShape, color: string): string {
  return `data:image/svg+xml;charset=utf-8,${encodeURIComponent(patternSvg(shape, color))}`;
}

// Loads a symbol or a tile of a pattern in a color on a transparent background, ready to
// add to the map
export async function loadPattern(shape: PatternShape, color: string): Promise<HTMLImageElement> {
  const image = new Image();
  image.src = patternUrl(shape, color);
  await image.decode();
  return image;
}
