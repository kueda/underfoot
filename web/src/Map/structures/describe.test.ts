import { describe, expect, it } from 'vitest';

import { type Structure, structureDescription, structureTitle } from './describe';

function fault(properties = {}): Structure {
  return { layer: 'faults', properties };
}

function fold(properties = {}): Structure {
  return { layer: 'folds', properties };
}

function dip(properties = {}): Structure {
  return { layer: 'dips', properties: { type: 'bedding', strike: 0, dip: 45, ...properties } };
}

describe('structureTitle', () => {
  it.each([
    [fault(), 'Fault'],
    [fault({ type: 'thrust' }), 'Thrust fault'],
    [fault({ type: 'strike-slip', slip: 'right-lateral' }), 'Right-lateral strike-slip fault'],
    [fold({ type: 'syncline' }), 'Syncline'],
    [fold({ type: 'anticline', overturned: true }), 'Overturned anticline'],
    [dip({ dip: 0 }), 'Horizontal layers'],
    [dip({ dip: 90 }), 'Vertical layers'],
  ])('of %o is %s', (structure, title) => {
    expect(structureTitle(structure)).toBe(title);
  });

  // Strike follows the right-hand rule, so layers dip to the right of it
  it.each([
    [0, 'E'], [90, 'S'], [148, 'SW'], [180, 'W'], [270, 'N'], [310, 'NE'], [359, 'E'],
  ])('says layers with a strike of %d dip %s', (strike, direction) => {
    expect(structureTitle(dip({ strike, dip: 21 }))).toBe(`Dips 21° ${direction}`);
  });
});

describe('structureDescription', () => {
  it('says so when the source does not say how a fault moved', () => {
    const description = structureDescription(fault({ certainty: 'certain' }));
    expect(description).toMatch(/doesn't say how they moved/);
    expect(description).not.toMatch(/triangles/);
  });

  it('only mentions triangles on faults that have them', () => {
    expect(structureDescription(fault({ type: 'thrust', dip_side: 'right' }))).toMatch(/triangles/);
    expect(structureDescription(fault({ type: 'thrust' }))).not.toMatch(/triangles/);
  });

  it('says how sure the source is of where it is', () => {
    expect(structureDescription(fault({ certainty: 'concealed' }))).toMatch(/hidden/);
    expect(structureDescription(fold({ type: 'syncline', certainty: 'approximate' })))
      .toMatch(/location is approximate/);
    expect(structureDescription(fault({ queried: true }))).toMatch(/questionable/);
    expect(structureDescription(fault({ queried: false }))).not.toMatch(/questionable/);
  });

  it('does not say both sides of an overturned fold slope away from it', () => {
    expect(structureDescription(fold({ type: 'anticline' }))).toMatch(/both sides/);
    expect(structureDescription(fold({ type: 'anticline', overturned: true })))
      .not.toMatch(/both sides/);
  });

  it('explains strike and dip', () => {
    expect(structureDescription(dip({ strike: 310, dip: 30 }))).toBe(
      'The layers of rock here slope down to the northeast at 30° from horizontal and run northwest–southeast (strike 310°).',
    );
  });

  it('does not call foliation layers', () => {
    expect(structureDescription(dip({ type: 'foliation' }))).toMatch(/^The foliation here slopes/);
  });

  it('gives no direction for horizontal layers', () => {
    expect(structureDescription(dip({ dip: 0 }))).toBe('The layers of rock here are horizontal.');
  });
});
