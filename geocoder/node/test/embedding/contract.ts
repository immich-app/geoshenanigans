import { geocoder } from './index';

type IsAny<T> = 0 extends (1 & T) ? true : false;
declare function typed<T>(check: IsAny<T> extends false ? true : never): void;

async function useGeocoder(dir: string, req: geocoder.PlanRequest, probe: geocoder.SmokePoints) {
  const handle = await geocoder.open(dir);
  const info = handle.info();
  typed<typeof info.selection>(true);
  const credits = handle.credits();
  typed<typeof credits[number]['licence']>(true);
  const answer = await handle.reverse(1, 2);
  typed<typeof answer.address>(true);
  // @ts-expect-error Address fields are text.
  const road: number = answer.address?.road;
  const line = geocoder.immichLine(answer);
  typed<typeof line.city>(true);
  const daily = await geocoder.planDailyUpdate(dir, req);
  typed<typeof daily.kind>(true);
  const plan = geocoder.planUpdate(req);
  if (plan.kind === 'patch') {
    typed<typeof plan.patches[number]['bytes']>(true);
    // @ts-expect-error A patch plan has no fresh-install reason.
    plan.reason;
  }
  // @ts-expect-error The planner requires a typed request.
  geocoder.planUpdate('invalid');
  const manifest = req.builds[req.latest.latest].manifest;
  typed<typeof manifest.presets[number]['selections']['poi_tier']>(true);
  typed<typeof manifest.presets[number]['audience']>(true);
  const memory: number | undefined = manifest.presets[0].recommended_memory_bytes;
  // @ts-expect-error Cities omits the free-memory recommendation.
  const requiredMemory: number = manifest.presets[0].recommended_memory_bytes;
  const estimates = manifest.presets[0].update_estimates;
  if (estimates?.ssd_seconds && estimates.hdd_seconds) {
    const ssd: [number, number] = estimates.ssd_seconds;
    const hdd: [number, number] = estimates.hdd_seconds;
    typed<typeof ssd[number]>(true);
  }
  // @ts-expect-error A mirror can omit the SSD range.
  estimates?.ssd_seconds[0];
  const major = manifest.axes.poi_tier.values.major;
  // @ts-expect-error A manifest may omit the whole-world figure.
  major.count.toLocaleString();
  // @ts-expect-error A manifest may omit the region map.
  major.count_by_region.europe;
  const pois: number | undefined = major.count_by_region?.europe;
  const water: number | undefined = manifest.axes.water.values.all.count;
  if (major.count !== undefined) major.count.toLocaleString();
  const audience: string | string[] | undefined = manifest.presets[0].audience;
  typed<typeof manifest.axes.region.values[string]>(true);
  // @ts-expect-error The manifest keys its axes by Selection field names.
  manifest.axes.poiTier;
  const axes: Record<keyof geocoder.Selection, { values: Record<string, unknown> }> = manifest.axes;
  const selection = geocoder.resolveSelection(manifest, 'cities', { region: 'oceania' }, 'immich');
  typed<typeof selection.names>(true);
  const storedBytes: number | undefined = manifest.search_budgets?.['europe/admin/simplified/major/all']?.search_bytes;
  const budget = geocoder.searchBudget(manifest, selection);
  if (budget) geocoder.planUpdate({ ...req, ...budget });
  // @ts-expect-error An older manifest can omit the budget.
  budget.searchScratch.toString();
  // @ts-expect-error Only published selection axes can be overridden.
  geocoder.resolveSelection(manifest, 'cities', { unknown: 'value' }, 'host');
  // @ts-expect-error Only host and immich can request a preset.
  geocoder.resolveSelection(manifest, 'cities', {}, 'other');
  if (req.local) {
    const matches = geocoder.stampMatches(req.local, null, 'cities', {});
    typed<typeof matches>(true);
    const online: boolean = geocoder.stampMatches(req.local, manifest, 'cities', { names: 'en' });
  }
  const files = geocoder.resolveFiles(manifest, req.wanted, false);
  typed<typeof files.files[string]['source']>(true);
  // @ts-expect-error A path alone cannot describe the selection.
  await geocoder.assemble(dir, dir, 'flat');
  const verified = await geocoder.verifyFiles(dir, files);
  typed<typeof verified[string]>(true);
  if (req.local) await geocoder.publish(dir, dir, 'next', req.local, manifest, false, probe, []);
  await handle.close();
}
