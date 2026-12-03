import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';

test('a refused worker rejects its promise and releases the event loop', { skip: process.platform !== 'linux' }, () => {
  const here = dirname(fileURLToPath(import.meta.url));
  const dir = mkdtempSync(join(tmpdir(), 'geocoder-workers-'));
  try {
    const interposer = join(dir, 'refuse.so');
    execFileSync('cc', ['-shared', '-fPIC', join(here, 'refuse-thread.c'), '-ldl', '-o', interposer]);
    const library = process.env.GEOCODER_NODE ?? join(here, '../target/release/libgeocoder_node.so');
    const probe = `
      import assert from 'node:assert/strict';
      import { writeFileSync, unlinkSync } from 'node:fs';
      const [library, dir] = process.argv.slice(1);
      const addon = {exports: {}};
      process.dlopen(addon, library);
      const api = addon.exports.geocoder ?? addon.exports;
      const files = {files: {}, objects: []};
      const arm = process.env.GEOCODER_REFUSE_THREAD;
      writeFileSync(arm, '');
      const refused = api.verifyFiles(dir, files);
      assert.ok(refused instanceof Promise);
      await assert.rejects(refused, /start worker/);
      assert.throws(() => api.createTransportDecoder(dir, []), /start worker/);
      unlinkSync(arm);
      await assert.rejects(api.verifyFiles(dir, files), /unexpected file/);
      console.log('settled');
    `;
    const output = execFileSync(process.execPath, ['--input-type=module', '-e', probe, library, dir], {
      env: { ...process.env, LD_PRELOAD: interposer, GEOCODER_REFUSE_THREAD: join(dir, 'armed') },
      cwd: dir, timeout: 15000, stdio: ['ignore', 'pipe', 'pipe'],
    });
    assert.match(output.toString(), /settled/);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});
