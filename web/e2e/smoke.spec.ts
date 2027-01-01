import path from 'node:path';
import { expect, type Locator, type Page, test } from '@playwright/test';
import { PNG } from 'pngjs';

// A cut-down copy of the real pack, built by fixtures/make-oakland-pack.sh
const PACK_ZIP = path.join(import.meta.dirname, 'fixtures', 'us-ca-oakland.pmtiles.zip');

// Points inside large rock units where the map first opens the fixture pack, in the 1280x720
// Desktop Chrome viewport, and the fill colors mapStyles.ts gives their lithologies
const ROCK_UNIT_PIXELS = [
  { x: 250, y: 470, lithology: 'artificial', rgb: [255, 192, 203] },
  { x: 350, y: 400, lithology: 'sand', rgb: [255, 203, 35] },
  { x: 230, y: 560, lithology: 'water', rgb: [31, 120, 180] },
];
// Leeway per color channel, in case another platform's renderer blends slightly differently
const COLOR_TOLERANCE = 8;

// A vertex of Palo Seco Creek in the fixture pack's water tiles, which flows into Sausal Creek
const PALO_SECO_CREEK = { lat: 37.810733294812074, lng: -122.18337535858156 };
// About 5px from that vertex at zoom 11, off to the side of the creek, and more than 10px from
// any other waterway
const NEAR_PALO_SECO_CREEK = { lat: 37.81161588879832, lng: -122.18207200824331 };
// A vertex of lower Sausal Creek, which Palo Seco Creek and several other creeks flow into
const SAUSAL_CREEK = { lat: 37.78774223089044, lng: -122.22367286682129 };
// Between a reverse fault and a strike and dip measurement in the fixture pack's structure tiles,
// both within 12px at zoom 15
const STRUCTURES = { lat: 37.80519, lng: -122.18037 };
// The colors flowTrace.ts gives traces. Nothing else on the water map is magenta or green.
const DOWNSTREAM_RGB = [230, 0, 230];
const UPSTREAM_RGB = [0, 158, 58];
// The color mapStyles.ts gives natural waterways and waterbodies
const WATER_RGB = [31, 120, 180];
// The color mapStyles.ts gives roads on the rocks map
const ROAD_RGB = [80, 80, 80];

const MANIFEST = {
  packs: [
    {
      admin1: 'United States',
      admin2: 'California',
      bbox: {
        bottom: 37.6249329829376,
        left: -122.37608299613,
        right: -122.00107120948,
        top: 37.9999225069647,
      },
      description: 'Oakland, CA, USA. Mostly for testing some place small.',
      id: 'us-ca-oakland',
      name: 'Oakland, CA, USA',
      pmtiles_path: 'us-ca-oakland.pmtiles.zip',
      updated_at: '2026-09-16T05:52:48.284014',
    },
    // The same data under another id, for switching to a pack that isn't downloaded yet
    {
      admin1: 'United States',
      admin2: 'California',
      bbox: {
        bottom: 37.6249329829376,
        left: -122.37608299613,
        right: -122.00107120948,
        top: 37.9999225069647,
      },
      description: 'The Oakland pack under another name.',
      id: 'us-ca-berkeley',
      name: 'Berkeley, CA, USA',
      pmtiles_path: 'us-ca-berkeley.pmtiles.zip',
      updated_at: '2026-09-16T05:52:48.284014',
    },
  ],
  updated_at: '2026-09-16T05:52:48.284014',
};

// The app is on a different origin, so it can only read responses that allow it
const CORS_HEADERS = { 'Access-Control-Allow-Origin': '*' };

test.beforeEach(async ({ page }) => {
  // Stand in for static.underfoot.rocks so tests don't depend on the real CDN
  await page.route('https://static.underfoot.rocks/**', route => {
    const { pathname } = new URL(route.request().url());
    if (pathname === '/manifest.json') {
      return route.fulfill({ headers: CORS_HEADERS, json: MANIFEST });
    }
    if (MANIFEST.packs.some(pack => pathname === `/${pack.pmtiles_path}`)) {
      return route.fulfill({ headers: CORS_HEADERS, path: PACK_ZIP });
    }
    return route.fulfill({ headers: CORS_HEADERS, status: 404 });
  });
});

// The app shows an alert when a pack fails to load
function collectAlerts(page: Page) {
  const alerts: string[] = [];
  page.on('dialog', dialog => {
    alerts.push(dialog.message());
    void dialog.dismiss();
  });
  return alerts;
}

async function downloadOaklandPack(page: Page) {
  await page.getByRole('button', { name: 'Download map data' }).click();
  const packsDialog = page.getByRole('dialog', { name: 'Packs' });
  // The pack is nested under United States and California, neither of which is a pack
  await packsDialog.getByRole('button', { name: 'United States' }).click();
  await packsDialog.getByRole('button', { name: 'California' }).click();
  const pack = packsDialog.getByRole('listitem').filter({ hasText: 'Oakland, CA, USA' });
  await pack.getByRole('button', { name: 'download' }).click();
  // Downloading a pack makes it the current pack when there isn't one
  await expect(pack.getByRole('radio')).toBeChecked();
  await packsDialog.getByRole('button', { name: 'close', exact: true }).click();
  await expect(packsDialog).toBeHidden();
}

function colorMatches(drawn: number[], rgb: number[]) {
  return drawn.every((value, i) => Math.abs(value - rgb[i]) <= COLOR_TOLERANCE);
}

// How many pixels of the page are drawn in a color, leaving out the buttons that toggle traces,
// which use their trace's color for their icon while it's showing
async function pixelCount(page: Page, rgb: number[]) {
  const screenshot = PNG.sync.read(await page.screenshot({
    mask: [page.getByRole('button', { name: /^Trace (down|up)stream$/ })],
    maskColor: 'white',
  }));
  let count = 0;
  for (let offset = 0; offset < screenshot.data.length; offset += 4) {
    if (colorMatches([...screenshot.data.subarray(offset, offset + 3)], rgb)) count += 1;
  }
  return count;
}

test('downloads a pack and shows its rocks on the map', async ({ page }) => {
  const alerts = collectAlerts(page);
  await page.goto('/');
  await downloadOaklandPack(page);

  // The bottom sheet names the rock unit under the crosshairs, which only works once the map has
  // loaded the pack's tiles and read its rock unit attributes
  await expect(page.locator('.MapBottomSheetHeader h3')).toHaveText(
    'Joaquin Miller Formation (Late Cretaceous, Cenomanian)',
  );

  // The bottom sheet reads features from the loaded tiles, not from what WebGL drew, so also
  // check the drawn colors. MapLibre doesn't keep its drawing buffer around to read back, but a
  // screenshot captures the page as displayed.
  await expect(async () => {
    const screenshot = PNG.sync.read(await page.screenshot());
    for (const { x, y, lithology, rgb } of ROCK_UNIT_PIXELS) {
      const offset = (screenshot.width * y + x) * 4;
      const drawn = [...screenshot.data.subarray(offset, offset + 3)];
      const where = `${lithology} at (${x}, ${y})`;
      expect(
        colorMatches(drawn, rgb),
        `${where} is rgb(${drawn.join(',')}), not rgb(${rgb.join(',')})`,
      ).toBe(true);
    }
  }).toPass({ timeout: 10_000 });
  expect(alerts).toEqual([]);
});

test('defines geologic terms while offline', async ({ context, page }) => {
  const alerts = collectAlerts(page);
  await page.goto('/');
  await downloadOaklandPack(page);
  await expect(page.locator('.MapBottomSheetHeader h3')).toHaveText(
    'Joaquin Miller Formation (Late Cretaceous, Cenomanian)',
  );
  await context.setOffline(true);

  await page.locator('.MapBottomSheetHeaderPreview').getByRole('button', { name: 'Shale' }).click();
  const definition = page.getByRole('dialog', { name: 'Shale' });
  await expect(definition).toContainText('Rock made of hardened mud');
  await definition.getByRole('button', { name: 'Close' }).click();
  await expect(definition).toBeHidden();

  // The bottom sheet can be dragged, which shouldn't get in the way of tapping terms in it
  await page.getByRole('button', { name: 'show full feature properties' }).click();
  await page.locator('.MapBottomSheetBody .GlossaryTerm').first().click();
  await expect(page.getByRole('button', { name: 'Close' })).toBeVisible();
  expect(alerts).toEqual([]);
});

test('does not define a term when dragging the bottom sheet by it', async ({ page }) => {
  await page.goto('/');
  await downloadOaklandPack(page);
  const term = page.locator('.MapBottomSheetHeaderPreview').getByRole('button', { name: 'Shale' });
  const box = await term.boundingBox();
  if (!box) throw new Error('The term is not on the page');
  const x = box.x + box.width / 2;
  const y = box.y + box.height / 2;

  await page.mouse.move(x, y);
  await page.mouse.down();
  await page.mouse.move(x, y - 500, { steps: 15 });
  await page.mouse.up();
  await expect(page.locator('.MapBottomSheet')).toHaveClass(/open/);
  await expect(page.getByRole('dialog', { name: 'Shale' })).toBeHidden();

  // Terms still work after a drag
  await term.click();
  await expect(page.getByRole('dialog', { name: 'Shale' })).toBeVisible();
});

test('traces where water flows downstream from a waterway', async ({ page }) => {
  const alerts = collectAlerts(page);
  // Opens the water map centered on the creek, which the map zooms to once the pack loads
  const { lat, lng } = PALO_SECO_CREEK;
  await page.goto(`/#map=11/${lat}/${lng}&type=water`);
  await downloadOaklandPack(page);
  await expect(page.locator('.MapBottomSheetHeader h3')).toHaveText('Palo Seco Creek');
  // The creeks and the bay, about 50,000 pixels once the map has drawn them
  let waterBefore = 0;
  await expect(async () => {
    waterBefore = await pixelCount(page, WATER_RGB);
    expect(waterBefore).toBeGreaterThan(10000);
  }).toPass({ timeout: 10_000 });

  const traceButton = page.getByRole('button', { name: 'Trace downstream' });
  await expect(traceButton).toHaveAttribute('aria-pressed', 'false');
  await traceButton.click();
  await expect(traceButton).toHaveAttribute('aria-pressed', 'true');
  // The trace runs from Palo Seco Creek down Sausal Creek, about 950 pixels at zoom 11. Far
  // fewer would mean it stopped short.
  await expect(async () => {
    expect(await pixelCount(page, DOWNSTREAM_RGB)).toBeGreaterThan(500);
  }).toPass({ timeout: 10_000 });
  // The rest of the water fades so the trace stands out, whatever colors someone can see
  expect(await pixelCount(page, WATER_RGB)).toBeLessThan(waterBefore / 10);

  await traceButton.click();
  await expect(traceButton).toHaveAttribute('aria-pressed', 'false');
  await expect(async () => {
    expect(await pixelCount(page, DOWNSTREAM_RGB)).toBe(0);
    expect(await pixelCount(page, WATER_RGB)).toBeGreaterThan(waterBefore * 0.9);
  }).toPass({ timeout: 10_000 });
  expect(alerts).toEqual([]);
});

test('traces where water comes from upstream of a waterway', async ({ page }) => {
  const alerts = collectAlerts(page);
  const { lat, lng } = SAUSAL_CREEK;
  await page.goto(`/#map=11/${lat}/${lng}&type=water`);
  await downloadOaklandPack(page);
  await expect(page.locator('.MapBottomSheetHeader h3')).toHaveText('Sausal Creek');

  const traceButton = page.getByRole('button', { name: 'Trace upstream' });
  await expect(traceButton).toHaveAttribute('aria-pressed', 'false');
  await traceButton.click();
  await expect(traceButton).toHaveAttribute('aria-pressed', 'true');
  // Sausal Creek and the creeks that flow into it, like Palo Seco and Shephard Creeks, about 650
  // pixels at zoom 11. Far fewer would mean it left some out.
  await expect(async () => {
    expect(await pixelCount(page, UPSTREAM_RGB)).toBeGreaterThan(350);
  }).toPass({ timeout: 10_000 });
  expect(await pixelCount(page, DOWNSTREAM_RGB)).toBe(0);

  await traceButton.click();
  await expect(traceButton).toHaveAttribute('aria-pressed', 'false');
  await expect(async () => {
    expect(await pixelCount(page, UPSTREAM_RGB)).toBe(0);
  }).toPass({ timeout: 10_000 });
  expect(alerts).toEqual([]);
});

test('picks a waterway that is a few pixels from the crosshairs', async ({ page }) => {
  const alerts = collectAlerts(page);
  const { lat, lng } = NEAR_PALO_SECO_CREEK;
  await page.goto(`/#map=11/${lat}/${lng}&type=water`);
  await downloadOaklandPack(page);
  // Waterways are only a couple of pixels wide, too thin to put the crosshairs right on
  await expect(page.locator('.MapBottomSheetHeader h3')).toHaveText('Palo Seco Creek');
  await expect(page.getByRole('button', { name: 'Trace downstream' })).toBeVisible();
  expect(alerts).toEqual([]);
});

test('shows and hides faults and strike and dip', async ({ page }) => {
  const alerts = collectAlerts(page);
  const { lat, lng } = STRUCTURES;
  // Symbols hide each other where they overlap, so this is zoomed in enough that they don't
  await page.goto(`/#map=15/${lat}/${lng}`);
  await downloadOaklandPack(page);
  const header = page.locator('.MapBottomSheetHeader');
  // Faults start out showing and strike and dip doesn't
  await expect(header).toContainText('Reverse fault');

  const button = page.getByRole('button', { name: 'Layers and legend' });
  await button.click();
  await page.getByRole('checkbox', { name: 'Strike and dip' }).click();
  await expect(header).toContainText(/Dips \d+° [NESW]+/);
  await page.getByRole('checkbox', { name: 'Strike and dip' }).click();
  await expect(header).toContainText('Reverse fault');
  await page.getByRole('checkbox', { name: 'Faults and folds' }).click();
  await expect(header).not.toContainText(/fault|Dips/);
  await page.keyboard.press('Escape');

  // Only the rocks map has them
  await page.getByRole('button', { name: 'open drawer' }).click();
  await page.getByRole('button', { name: 'Water', exact: true }).click();
  await button.click();
  await expect(page.getByRole('checkbox', { name: 'Trails' })).toBeVisible();
  await expect(page.getByRole('checkbox', { name: 'Faults and folds' })).toBeHidden();
  expect(alerts).toEqual([]);
});

test('keeps buttons in one column unless the screen is too short', async ({ page }) => {
  const { lat, lng } = PALO_SECO_CREEK;
  await page.goto(`/#map=11/${lat}/${lng}&type=water`);
  await downloadOaklandPack(page);
  const names = ['Current location', 'Layers and legend', 'Trace downstream', 'Trace upstream'];
  async function buttonBoxes() {
    return Promise.all(names.map(async name => {
      const box = await page.getByRole('button', { name }).boundingBox();
      if (!box) throw new Error(`${name} is not on the page`);
      return box;
    }));
  }
  await expect(page.getByRole('button', { name: 'Trace upstream' })).toBeVisible();

  await page.setViewportSize({ width: 375, height: 667 });
  await expect(async () => {
    const boxes = await buttonBoxes();
    expect(new Set(boxes.map(({ x }) => x)).size).toBe(1);
    // Listed from the bottom up
    expect(boxes.map(({ y }) => y)).toEqual(boxes.map(({ y }) => y).sort((a, b) => b - a));
  }).toPass({ timeout: 5_000 });

  await page.setViewportSize({ width: 667, height: 375 });
  await expect(async () => {
    const [location, layers, downstream, upstream] = await buttonBoxes();
    expect(layers.x).toBe(location.x);
    expect(upstream.x).toBe(downstream.x);
    expect(downstream.x + downstream.width).toBeLessThan(location.x);
    expect(downstream.y).toBe(location.y);
  }).toPass({ timeout: 5_000 });
});

test('shows and hides roads', async ({ page }) => {
  const { lat, lng } = STRUCTURES;
  // Past the maxzoom of the road tiles, where MapLibre leaves roads out of tiles if they're all
  // hidden, which shouldn't keep them from showing again
  await page.goto(`/#map=15/${lat}/${lng}`);
  await downloadOaklandPack(page);
  let roadsBefore = 0;
  await expect(async () => {
    roadsBefore = await pixelCount(page, ROAD_RGB);
    expect(roadsBefore).toBeGreaterThan(5000);
  }).toPass({ timeout: 10_000 });

  const button = page.getByRole('button', { name: 'Layers and legend' });
  async function toggleAllRoads() {
    await button.click();
    for (const name of ['Major highways', 'Other roads and bike paths', 'Trails']) {
      await page.getByRole('checkbox', { name }).click();
    }
    await page.keyboard.press('Escape');
  }
  await toggleAllRoads();
  // A few pixels of other things, like the edges of letters, are the same color
  await expect(async () => {
    expect(await pixelCount(page, ROAD_RGB)).toBeLessThan(roadsBefore / 10);
  }).toPass({ timeout: 10_000 });

  // Load tiles without any roads showing
  await page.goto(`/#map=15/${lat + 0.02}/${lng}`);
  await expect(page.locator('.MapBottomSheetHeader')).not.toContainText('Reverse fault');
  await page.goto(`/#map=15/${lat}/${lng}`);
  await expect(page.locator('.MapBottomSheetHeader')).toContainText('Reverse fault');
  await toggleAllRoads();
  await expect(async () => {
    expect(await pixelCount(page, ROAD_RGB)).toBeGreaterThan(roadsBefore * 0.9);
  }).toPass({ timeout: 10_000 });
});

test('draws a profile along a line while offline', async ({ context, page }) => {
  const alerts = collectAlerts(page);
  const { lat, lng } = STRUCTURES;
  await page.goto(`/#map=11/${lat}/${lng}`);
  await downloadOaklandPack(page);
  const heading = page.locator('.MapBottomSheetHeader h3');
  await expect(heading).not.toHaveText('Unknown');
  await context.setOffline(true);

  const button = page.getByRole('button', { name: 'Draw a profile' });
  await button.click();
  await expect(button).toHaveAttribute('aria-pressed', 'true');
  const chart = page.getByRole('slider', { name: 'Position along the profile' });
  await expect(chart).toBeInViewport({ ratio: 1 });
  const header = page.locator('.MapBottomSheetHeader');
  await expect(header).toContainText('1.3 of 2.5 km');
  await expect(header).toContainText(/Elevation\d+ m/);
  expect(await chart.locator('polygon').count()).toBeGreaterThan(1);
  expect(await chart.locator('.fault').count()).toBeGreaterThan(0);
  expect(await chart.locator('.dip').count()).toBeGreaterThan(0);

  // Moving along the profile moves the dot on the map
  const spot = page.locator('.ProfileSpot');
  const spotX = async () => (await spot.boundingBox())!.x;
  const middleX = await spotX();
  const chartBox = (await chart.boundingBox())!;
  await page.mouse.move(chartBox.x + chartBox.width / 2, chartBox.y + 50);
  await page.mouse.down();
  await page.mouse.move(chartBox.x + chartBox.width - 1, chartBox.y + 50, { steps: 5 });
  await page.mouse.up();
  await expect(header).toContainText('2.5 of 2.5 km');
  expect(await spotX()).toBeGreaterThan(middleX + 100);

  // So does choosing a unit
  await page.getByRole('list', { name: 'Units along the profile' })
    .getByRole('button').first().click();
  await expect(header).not.toContainText('2.5 of 2.5 km');
  expect(await spotX()).toBeLessThan(middleX);

  // Dragging an end of the line changes the profile, but doesn't pan the map
  const hash = new URL(page.url()).hash;
  const end = page.locator('.ProfileLineEnd').filter({ hasText: 'B' });
  const endBox = (await end.boundingBox())!;
  const endX = endBox.x + endBox.width / 2;
  const endY = endBox.y + endBox.height / 2;
  await page.mouse.move(endX, endY);
  await page.mouse.down();
  await page.mouse.move(endX - 300, endY, { steps: 5 });
  await page.mouse.up();
  await expect(header).not.toContainText('2.5 km');
  expect(new URL(page.url()).hash).toBe(hash);

  await page.getByRole('button', { name: 'close profile' }).click();
  await expect(chart).toBeHidden();
  await expect(end).toBeHidden();
  await expect(button).toHaveAttribute('aria-pressed', 'false');

  // Only the rocks map has it, and switching closes it
  await button.click();
  await expect(chart).toBeVisible();
  await page.getByRole('button', { name: 'open drawer' }).click();
  await page.getByRole('button', { name: 'Water', exact: true }).click();
  await expect(chart).toBeHidden();
  await expect(button).toBeHidden();
  expect(alerts).toEqual([]);
});

test('follows trails between the ends of a profile while offline', async ({ context, page }) => {
  const alerts = collectAlerts(page);
  const { lat, lng } = STRUCTURES;
  await page.goto(`/#map=11/${lat}/${lng}`);
  await downloadOaklandPack(page);
  await expect(page.locator('.MapBottomSheetHeader h3')).not.toHaveText('Unknown');
  await context.setOffline(true);
  await page.getByRole('button', { name: 'Draw a profile' }).click();
  const header = page.locator('.MapBottomSheetHeader');
  await expect(header).toContainText('of 2.5 km');

  const followTrails = page.getByLabel('Follow trails');
  await followTrails.click();
  await expect(header).toContainText(/of \d/);
  await expect(header).not.toContainText('of 2.5 km');
  await expect(page.getByText('None connect A and B')).toBeHidden();

  // It goes back to the same straight line
  await followTrails.click();
  await expect(header).toContainText('of 2.5 km');
  expect(alerts).toEqual([]);
});

test('adds, moves, and removes points of a profile', async ({ page }) => {
  const { lat, lng } = STRUCTURES;
  await page.goto(`/#map=11/${lat}/${lng}`);
  await downloadOaklandPack(page);
  await expect(page.locator('.MapBottomSheetHeader h3')).not.toHaveText('Unknown');
  await page.getByRole('button', { name: 'Draw a profile' }).click();
  const header = page.locator('.MapBottomSheetHeader');
  await expect(header).toContainText('of 2.5 km');
  const centerOf = async (locator: Locator) => {
    const box = (await locator.boundingBox())!;
    return { x: box.x + box.width / 2, y: box.y + box.height / 2 };
  };
  const ends = page.locator('.ProfileLineEnd');
  // The map zooms to the line first
  let lastX = NaN;
  await expect.poll(async () => {
    const previousX = lastX;
    lastX = (await centerOf(ends.first())).x;
    return lastX - previousX;
  }).toBe(0);
  const a = await centerOf(ends.filter({ hasText: 'A' }));
  const b = await centerOf(ends.filter({ hasText: 'B' }));
  const point = page.getByRole('button', { name: 'Remove this point' });

  // Tapping the line adds a point to it instead of panning the map there
  const hash = new URL(page.url()).hash;
  const x = a.x + (b.x - a.x) / 4;
  await page.mouse.click(x, a.y + 5);
  await expect(point).toHaveCount(1);
  expect((await centerOf(point)).x).toBeCloseTo(x, 0);
  await expect(header).toContainText('of 2.5 km');
  expect(new URL(page.url()).hash).toBe(hash);

  // Dragging it bends the line, and isn't the same as tapping it
  await page.mouse.move(x, a.y);
  await page.mouse.down();
  await page.mouse.move(x, a.y - 100, { steps: 5 });
  await page.mouse.up();
  await expect(header).not.toContainText('of 2.5 km');
  await expect(point).toHaveCount(1);

  // Dropping one end close to the other closes the loop
  await page.mouse.move(b.x, b.y);
  await page.mouse.down();
  await page.mouse.move(a.x + 12, a.y + 8, { steps: 5 });
  await page.mouse.up();
  await expect.poll(() => centerOf(ends.filter({ hasText: 'B' }))).toEqual(a);
  await page.mouse.move(a.x, a.y);
  await page.mouse.down();
  await page.mouse.move(b.x, b.y, { steps: 5 });
  await page.mouse.up();

  await point.click();
  await expect(point).toHaveCount(0);
  await expect(header).toContainText('of 2.5 km');
});

// MapLibre adds `/<bearing>/<pitch>` to the `map=<zoom>/<lat>/<lng>` hash once either isn't 0
function hashMapParts(page: Page) {
  return new URL(page.url()).hash.match(/map=([^&]*)/)?.[1].split('/') ?? [];
}

test('does not rotate or tilt the map', async ({ page }) => {
  const alerts = collectAlerts(page);
  // A shared link with a bearing and pitch, like one copied from a rotated, tilted map
  const { lat, lng } = PALO_SECO_CREEK;
  await page.goto(`/#map=11/${lat}/${lng}/-96.8/45`);
  await downloadOaklandPack(page);
  await expect(page.locator('.MapBottomSheetHeader h3')).not.toBeEmpty();

  const center = { x: 640, y: 360 };
  async function drag(dx: number, dy: number, button: 'left' | 'right' = 'left') {
    await page.mouse.move(center.x, center.y);
    await page.mouse.down({ button });
    await page.mouse.move(center.x + dx, center.y + dy, { steps: 10 });
    await page.mouse.up({ button });
  }
  // Right-drag and Control-drag rotate the map when rotation is enabled
  await drag(200, 0, 'right');
  await page.keyboard.down('Control');
  await drag(200, 0);
  await page.keyboard.up('Control');
  // So do Shift and the arrow keys
  await page.locator('.maplibregl-canvas').focus();
  await page.keyboard.press('Shift+ArrowLeft');
  // Pan so the hash has definitely caught up with whatever the drags did
  const latBefore = hashMapParts(page)[1];
  await drag(0, 100);
  await expect(() => expect(hashMapParts(page)[1]).not.toBe(latBefore)).toPass();
  expect(hashMapParts(page)).toHaveLength(3);
  expect(alerts).toEqual([]);
});

test('prompts to download a linked pack when only the URL hash changes', async ({ page }) => {
  const alerts = collectAlerts(page);
  await page.goto('/');
  await downloadOaklandPack(page);
  await expect(page.locator('.MapBottomSheetHeader h3')).not.toBeEmpty();

  // Like pasting a shared link into the address bar of a window that already has the app open,
  // which only changes the hash and doesn't reload the page
  const { lat, lng } = SAUSAL_CREEK;
  const hash = `map=11/${lat}/${lng}&type=water&pack=us-ca-berkeley`;
  await page.evaluate(newHash => {
    window.location.hash = newHash;
  }, hash);
  const packsDialog = page.getByRole('dialog', { name: 'Packs' });
  await expect(packsDialog).toBeVisible();
  await expect(page.getByRole('tooltip')).toHaveText('Download this pack to open the shared map');

  const pack = packsDialog.getByRole('listitem').filter({ hasText: 'Berkeley, CA, USA' });
  await pack.getByRole('button', { name: 'download' }).click();
  // The dialog closes once the linked pack is downloaded and current
  await expect(packsDialog).toBeHidden();
  // The linked map type and location, not the pack's starting view
  await expect(page.locator('.MapBottomSheetHeader h3')).toHaveText('Sausal Creek');
  expect(new URL(page.url()).hash).toContain('pack=us-ca-berkeley');
  expect(alerts).toEqual([]);
});
