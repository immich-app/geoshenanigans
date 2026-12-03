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
  const files = geocoder.resolveFiles(manifest, req.wanted, false);
  typed<typeof files.files[string]['source']>(true);
  // @ts-expect-error A path alone cannot describe the selection.
  await geocoder.assemble(dir, dir, 'flat');
  const verified = await geocoder.verifyFiles(dir, files);
  typed<typeof verified[string]>(true);
  if (req.local) await geocoder.publish(dir, dir, 'next', req.local, manifest, false, probe, []);
  await handle.close();
}
