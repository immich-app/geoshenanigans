// The binding: reverse geocoding finds a place in its cell, a boundary by its arcs, the water of
// the dataset's water dir and nothing off the globe. Place search uses an index shipped beside its
// dataset as is,
// rebuilds one shipped for other files, builds a missing one on the device, and refuses files
// replaced under a loaded geocoder; a dataset holding the chain files searches with the
// immich-profile core, any other with the format 3 index; the full profile opens only the full index the dataset
// downloaded, and builds none. A transport unit streamed into its decoder becomes its files,
// each of its sha256, or leaves the dir as it was.
//
//   cargo build --release && node --test test/*.test.mjs
//
// GEOCODER_NODE overrides the addon path (default: this crate's release build). The transport
// cases compress their units with the zstd command.
import assert from 'node:assert/strict';
import { execFileSync, spawn, spawnSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { once } from 'node:events';
import { cpSync, existsSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, renameSync, rmSync, statSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { after, test } from 'node:test';
import { fileURLToPath } from 'node:url';

const here = dirname(fileURLToPath(import.meta.url));
const addon = { exports: {} };
const library = process.env.GEOCODER_NODE ?? join(here, '../target/release/libgeocoder_node.so');
process.dlopen(addon, library);
const api = addon.exports.geocoder ?? addon.exports;
const { Geocoder, createTransportDecoder } = api;

const root = mkdtempSync(join(tmpdir(), 'geocoder-node-search-'));
after(() => rmSync(root, { recursive: true, force: true }));

const u16 = (v) => { const b = Buffer.alloc(2); b.writeUInt16LE(v); return b; };
const u32 = (v) => { const b = Buffer.alloc(4); b.writeUInt32LE(v); return b; };
const f32 = (v) => { const b = Buffer.alloc(4); b.writeFloatLE(v); return b; };
const varint = (v) => {
  const out = [];
  for (; v >= 0x80; v = Math.floor(v / 0x80)) out.push((v % 0x80) | 0x80);
  out.push(v);
  return Buffer.from(out);
};
const zigzag = (v) => (v >= 0 ? 2 * v : -2 * v - 1);

// The admin cell (S2, level 10) of (10.5, 20.5), inside the country: the server's
// cell_id_at_level(10.5, 20.5, DEFAULT_ADMIN_CELL_LEVEL).
const COUNTRY_CELL = 0x1129af0000000000n;
// The keys (cell id >> 32) of the admin cells of the places at (10.2, 20.5) and (10.7, 20.5).
const PLACE_CELL_KEYS = [0x1129cf00, 0x11290700];

// The admin cell index the builder writes (builder/src/cell_pairs.h) of one level-10 cell listing
// one id: the cell's parent record (its number, its leaf, the offset of its one block), the end of
// the records, the parent bitmap up to the parent's word, the ranks, the directory and the footer;
// the block's codes (one PLAIN row) and the list: one id of group 0 against 0, none of group 1.
function adminIndex(cell, id) {
  const number = cell >> 41n;
  const parent = Number(number >> 10n);
  const child = Number(number & 1023n);
  const leaf = Buffer.alloc(128);
  leaf.writeBigUInt64LE(1n << BigInt(child % 64), 8 * Math.floor(child / 64));
  const words = Math.floor(parent / 64) + 1;
  const bitmap = Buffer.alloc(8 * words);
  bitmap.writeBigUInt64LE(1n << BigInt(parent % 64), 8 * (words - 1));
  const cells = Buffer.concat([Buffer.from('GCP1'), Buffer.from([1, 1, 10, 0]), u32(parent), leaf, u32(0),
    u32(0xFFFFFFFF), bitmap, Buffer.alloc(4 * words), u32(8), u32(1), u32(words)]);
  const entries = Buffer.concat([u16(0), varint(1 << 1), varint(0), varint(zigzag(id))]);
  return [cells, entries];
}

// A string tier as the builder writes it (builder/src/string_files.h): FCC4, the strings
// front-coded in buckets cut by content (each a header of lcp and suffix length, a nibble each or
// 15 and a varint of the rest), the bucket table (each bucket's strings and bytes) and the footer
// after them.
function fcc4(strings) {
  const fnv = (b) => {
    let h = 1469598103934665603n;
    for (const c of b) h = ((h ^ BigInt(c)) * 0x100000001b3n) & 0xffffffffffffffffn;
    return h;
  };
  const vint = (v) => {
    const o = [];
    for (; v >= 0x80; v >>>= 7) o.push((v & 0x7f) | 0x80);
    o.push(v);
    return Buffer.from(o);
  };
  const header = (lcp, slen) =>
    Buffer.concat([Buffer.from([(Math.min(lcp, 15) << 4) | Math.min(slen, 15)]),
      lcp >= 15 ? vint(lcp - 15) : Buffer.alloc(0), slen >= 15 ? vint(slen - 15) : Buffer.alloc(0)]);
  const body = [];
  const table = [];
  let bucket = [];
  let span = 0;
  let count = 0;
  let prev = null;
  let buckets = 0;
  let raw = 0;
  const flush = () => {
    const b = Buffer.concat(bucket);
    body.push(b);
    table.push(u16(count), u16(b.length));
    bucket = [];
    span = 0;
    count = 0;
    buckets++;
  };
  for (const s of strings) {
    if (span && (span + s.length + 1 > 512 || (span >= 128 && (fnv(s) >> 32n) % 8n === 0n))) flush();
    let l = 0;
    if (span) while (l < Math.min(s.length, prev.length) && s[l] === prev[l]) l++;
    bucket.push(header(l, s.length - l), s.subarray(l));
    prev = s;
    span += s.length + 1;
    count++;
    raw += s.length + 1;
  }
  if (span) flush();
  return Buffer.concat([...body, ...table, u32(buckets), u32(strings.length), u32(raw), Buffer.from('FCC4')]);
}

const width = (v) => (v ? v.toString(2).length : 0);

// A closed ring of [lat, lng] degrees as one arc in e7 units (builder/src/arc_blocks.h): a flags
// byte (grid index 0, first-order deltas, base width b over 2 in bits 3-6, no box), the first
// vertex, then the zigzag deltas in groups of 16: a byte of the group's widths over b (lat << 4 |
// lng), then its lat and its lng deltas at those widths, LSB first. A short group's widths sum to
// 8 or more.
function arcOf(degrees) {
  const ring = degrees.map(([lat, lng]) => [Math.round(lat * 1e7), Math.round(lng * 1e7)]);
  const zl = ring.slice(1).map(([lat], i) => zigzag(lat - ring[i][0]));
  const zg = ring.slice(1).map(([, lng], i) => zigzag(lng - ring[i][1]));
  const b = 2 * Math.floor((Math.max(0, Math.max(...zl.map(width), ...zg.map(width)) - 15) + 1) / 2);
  const groups = [];
  for (let g = 0; g < zl.length; g += 16) {
    const lat = zl.slice(g, g + 16), lng = zg.slice(g, g + 16);
    let wl = Math.max(b, ...lat.map(width)), wg = Math.max(b, ...lng.map(width));
    while (lat.length < 16 && wl + wg < 8) {
      if (wl - b < 15) wl++;
      else wg++;
    }
    let bits = 0n, n = 0n;
    for (const [v, w] of [...lat.map((v) => [v, wl]), ...lng.map((v) => [v, wg])]) {
      bits |= BigInt(v) << n;
      n += BigInt(w);
    }
    const bytes = Buffer.alloc(Number((n + 7n) / 8n));
    for (let i = 0; i < bytes.length; i++) bytes[i] = Number((bits >> BigInt(8 * i)) & 0xffn);
    groups.push(Buffer.from([((wl - b) << 4) | (wg - b)]), bytes);
  }
  // The flags (grid index 0, e7 units), then the first vertex: its latitude + 90 degrees in 31 bits
  // and its longitude + 180 degrees above them, in 8 bytes.
  const head = Buffer.alloc(8);
  head.writeBigUInt64LE(BigInt(ring[0][0] + 900000000) | (BigInt(ring[0][1] + 1800000000) << 31n));
  return Buffer.concat([Buffer.from([(b / 2) << 3]), head, ...groups]);
}

// arc_index.bin (each arc slot's offset and then the end) and admin_ring_index.bin as the builder
// writes them (builder/src/fixed_index.h) of up to 256 values: one block of residuals from its line
// (line_k = (k s 257) >> 16 for its span s; r_k = v_k - v_0 - line_k - lo, lo the least, at the
// bits of the largest, LSB first), its directory entry (origin v_0 + lo, s, offset 0, the width)
// and the footer (count, OFX2).
function fixedIndex(values) {
  const v0 = values[0], s = values[values.length - 1] - v0;
  const line = (k) => Number((BigInt(k) * BigInt(s) * 257n) >> 16n);
  const d = values.map((v, k) => v - v0 - line(k));
  const lo = Math.min(0, ...d);
  const r = d.map((x) => x - lo);
  const top = Math.max(...r);
  const w = top ? 32 - Math.clz32(top) : 0;
  let bits = 0n;
  r.forEach((x, k) => { bits |= BigInt(x) << BigInt(k * w); });
  const body = Buffer.alloc(Math.ceil((values.length * w) / 8));
  for (let i = 0; i < body.length; i++) body[i] = Number((bits >> BigInt(8 * i)) & 0xffn);
  return Buffer.concat([body, u32((v0 + lo) >>> 0), u32(s), u32(0), Buffer.from([w]), u32(values.length), Buffer.from('OFX2')]);
}

// place_cells.bin (builder/src/place_files.h, PCL1) of `cells`, each [key, first row], all keys of
// one level, and `rows` visible rows: the keys >> shift (one past the key's trailing zeros) as an
// offset index (server/src/offset_index.rs: one Elias-Fano block, its directory and its footer),
// each cell's rows as an Elias-gamma code LSB first (n zeros, a one, the low n bits), a sample
// of the first row and code bit of every 64th cell, then the footer (cells, rows, where the
// codes start, the shift, "PCL1").
function placeCells(cells, rows) {
  const shift = 32 - Math.clz32((cells[0][0] & -cells[0][0]) >>> 0);
  const v = cells.map(([key]) => key >>> shift);
  const base = v[0], span = v[v.length - 1] - base;
  const l = span >>> 8 ? 31 - Math.clz32(span >>> 8) : 0;
  const lowBytes = Math.ceil((v.length * l) / 8);
  const block = Buffer.alloc(5 + lowBytes + Math.ceil(((span >>> l) + v.length) / 8));
  block.writeUInt32LE(base, 0);
  block[4] = l;
  const set = (from, bit) => { block[from + (bit >> 3)] |= 1 << (bit & 7); };
  v.forEach((x, i) => {
    for (let b = 0; b < l; b++) if (((x - base) >>> b) & 1) set(5, i * l + b);
    set(5 + lowBytes, ((x - base) >>> l) + i);
  });
  const keys = Buffer.concat([block, u32(0), u32(v.length), Buffer.from('OIX1')]);
  let bits = 0n, at = 0;
  const samples = [];
  cells.forEach(([, first], i) => {
    if (i % 64 === 0) samples.push(u32(first), u32(at));
    const count = (i + 1 < cells.length ? cells[i + 1][1] : rows) - first;
    const n = 31 - Math.clz32(count);
    bits |= ((BigInt(count & ((1 << n) - 1)) << 1n) | 1n) << BigInt(at + n);
    at += 2 * n + 1;
  });
  const counts = Buffer.alloc(Math.ceil(at / 8));
  for (let i = 0; i < counts.length; i++) counts[i] = Number((bits >> BigInt(8 * i)) & 0xffn);
  const footer = Buffer.concat([u32(cells.length), u32(rows), u32(keys.length), Buffer.from([shift, 0, 0, 0]), Buffer.from('PCL1')]);
  return Buffer.concat([keys, counts, ...samples, footer]);
}

// admin_polygons.bin of one record (server/src/lib.rs AdminRecords): its name, its area and its
// code 0, then the code table of its triple (country code, level << 4 | place type, rank) and
// the count, 1.
const oneRecord = (name, area, triple) => Buffer.concat([u32(name), f32(area), u16(0), triple, u16(1)]);

// A string pool's strings, each its rank as its id: [strings, id of each, the pool's strings].
function pool(names) {
  return [names.map((s) => Buffer.from(s)), names.map((_, rank) => rank), names.length];
}

// The layout of a dataset whose strings are a core tier of `size` strings.
const coreLayout = (size) => JSON.stringify({ tiers: Array.from({ length: 5 }, (_, t) => ({ start: t === 0 ? 0 : size, end: size })) });

// The country's ring: (10, 20) to (11, 21).
const COUNTRY = [[10, 20], [10, 21], [11, 21], [11, 20], [10, 20]];

// A dataset as the builder writes one: a country boundary of the ring `ring`, listed in the admin
// cell of COUNTRY_CELL, and two places named `names`.
function writeDataset(dir, names, ring = COUNTRY) {
  const [strings, [country, ...places], size] = pool(['Testland', ...names]);
  // The country's ring as one arc. Its ring block is one chunk of one ref, to slot 0, that ends
  // the ring.
  const arc = arcOf(ring);
  const rings = Buffer.from([(1 << 2) | 1, 0]);
  // Its record: its name, area, country code, admin level 2 (level << 4 | place type) and
  // rank_address, a country's 4; its ring block at 0, to the end of admin_rings.bin.
  const polygons = oneRecord(country, 1, Buffer.concat([Buffer.from('tl'), Buffer.from([2 << 4, 4])]));
  // The places, towns, as the builder lays them out (builder/src/place_files.h): visible nodes
  // by their admin cell's key, in one block (of 64 rows at most): its mask of the type fields its
  // rows hold (the place type, and 16 up for a node promoted, none here), then a row per node,
  // LSB first: its lat and lng order keys (f32 bit patterns in the floats' order, the block off
  // the place grid) less the block's least ones, its type's rank among the mask (no bits for a
  // mask of one type) and its name, at the block's widths; then the block table and the footer.
  // place_cells.bin holds each cell's key and rows (placeCells); none are hidden.
  const f32bits = (v) => f32(v).readUInt32LE(0);
  const orderKey = (bits) => (bits & 0x80000000 ? ~bits : bits | 0x80000000) >>> 0;
  const rows = places
    .map((name, i) => ({ key: PLACE_CELL_KEYS[i], lat: orderKey(f32bits(10.2 + i * 0.5)), lng: orderKey(f32bits(20.5)), name }))
    .sort((a, c) => a.key - c.key);
  const latBase = Math.min(...rows.map((r) => r.lat)), lngBase = Math.min(...rows.map((r) => r.lng));
  const wl = width(Math.max(...rows.map((r) => r.lat - latBase))), wg = width(Math.max(...rows.map((r) => r.lng - lngBase)));
  const wn = width(Math.max(...rows.map((r) => r.name)));
  let rowBits = 0n, at = 0n;
  for (const r of rows) {
    for (const [v, w] of [[r.lat - latBase, wl], [r.lng - lngBase, wg], [r.name, wn]]) {
      rowBits |= BigInt(v) << at;
      at += BigInt(w);
    }
  }
  const block = Buffer.alloc(Number((at + 7n) / 8n));
  for (let i = 0; i < block.length; i++) block[i] = Number((rowBits >> BigInt(8 * i)) & 0xffn);
  const town = 1;
  const nodes = Buffer.concat([u32(1 << town), block, u32(latBase), u32(lngBase), u32(0), Buffer.from([wl, wg, wn, 0]), u32(rows.length),
    Buffer.from('PNL6')]);
  const placeCellsFile = placeCells(rows.map((r, i) => [r.key, i]), rows.length);
  const [adminCells, adminEntries] = adminIndex(COUNTRY_CELL, 0);
  const files = {
    'admin_polygons.bin': polygons,
    'admin_ring_index.bin': fixedIndex([0, rings.length]),
    'admin_rings.bin': rings,
    'arc_index.bin': fixedIndex([0, arc.length]),
    'arc_vertices.bin': arc,
    // One cell listing the country (slot 0), not interior, so a lookup there tests the point
    // against the country's arc.
    'admin_cells.bin': adminCells,
    'admin_entries.bin': adminEntries,
    'place_cells.bin': placeCellsFile,
    'place_nodes.bin': nodes,
    // No hidden nodes: place_hidden.bin's footer alone (no rows, no names, widths 0, "PHD1").
    'place_hidden.bin': Buffer.concat([Buffer.alloc(12), Buffer.from('PHD1')]),
    'strings_core.bin': fcc4(strings),
    'strings_layout.json': coreLayout(size),
  };
  writeFiles(dir, files);
  return dir;
}

// Writes `files` into `dir` as a patch replaces a file: a new one renamed over it.
function writeFiles(dir, files) {
  for (const [name, bytes] of Object.entries(files)) {
    writeFileSync(join(dir, `${name}.new`), bytes);
    renameSync(join(dir, `${name}.new`), join(dir, name));
  }
}

// A water dir as the builder writes one (builder/src/water_layer.h), the admin files of a set of
// their own: Testsee, a lake (type code 2, water_meta.json's water/lake) of 0.02 degrees around
// (10.5, 20.5), listed in the admin cell of COUNTRY_CELL (about 10.47 to 10.56 by 20.43 to
// 20.52), not interior: the cell holds points outside it, as (10.5, 20.45). Its record carries its
// type code where a boundary's carries a country code; its one arc is no cut.
function writeWater(dir) {
  mkdirSync(dir, { recursive: true });
  const [strings, [lake], size] = pool(['Testsee']);
  const [cells, entries] = adminIndex(COUNTRY_CELL, 0);
  const arc = arcOf([[10.49, 20.49], [10.49, 20.51], [10.51, 20.51], [10.51, 20.49], [10.49, 20.49]]);
  writeFiles(dir, {
    'admin_polygons.bin': oneRecord(lake, 0.0004, Buffer.concat([u16(2), Buffer.from([0, 0])])),
    'admin_ring_index.bin': fixedIndex([0, 2]),
    'admin_rings.bin': Buffer.from([(1 << 2) | 1, 0]),
    'arc_index.bin': fixedIndex([0, arc.length]),
    'arc_vertices.bin': arc,
    'admin_cells.bin': cells,
    'admin_entries.bin': entries,
    'strings_core.bin': fcc4(strings),
    'strings_layout.json': coreLayout(size),
    'water_cut_arcs.bin': u32(0),
    'water_meta.json': JSON.stringify({ types: [{ code: 2, class: 'water', type: 'lake', rank: 20 }] }),
  });
}

// The chain files the builder ships beside a selection of the immich-profile core
// (builder/src/search_chains.cpp) of a dataset of writeDataset: one tuple, the country's slot 0,
// which both places and the country itself lie in; each column SDB1 (server/src/side_blocks.rs)
// of one block, FOR at width 0 from 0: every row of chain 0.
function writeChains(dir) {
  const column = (rows) => Buffer.concat([Buffer.from([0]), u32(0), Buffer.from([0]), u32(0), u32(rows), Buffer.from('SDB1')]);
  writeFiles(dir, { 'search_chains.bin': Buffer.from([1, 0]), 'place_chains.bin': column(2), 'admin_chains.bin': column(1) });
  return dir;
}

let datasets = 0;
const dataset = (names, ring) => {
  const dir = join(root, `ds${datasets++}`);
  mkdirSync(dir);
  return writeDataset(dir, names, ring);
};

test('reverse geocoding finds a place in its cell', async () => {
  const geocoder = Geocoder.load(dataset(['Testville', 'Otherton']));

  assert.equal(JSON.parse(await geocoder.reverseGeocode(10.2, 20.5)).address.town, 'Testville');
  assert.equal(JSON.parse(await geocoder.reverseGeocode(10.7, 20.5)).address.town, 'Otherton');
});

test('every reverse answer carries the licence of its data', async () => {
  const geocoder = Geocoder.load(dataset(['Testville', 'Otherton']));

  assert.equal(JSON.parse(await geocoder.reverseGeocode(10.2, 20.5)).licence, 'Data © OpenStreetMap contributors, ODbL 1.0. http://osm.org/copyright');
});

test('reverse geocoding inside the country finds it by its arcs', async () => {
  const geocoder = Geocoder.load(dataset(['Testville', 'Otherton']));

  assert.equal(JSON.parse(await geocoder.reverseGeocode(10.5, 20.5)).address.country, 'Testland');
});

test('reverse geocoding finds the water of the dataset\'s water dir, last in the answer', async () => {
  const dir = dataset(['Testville', 'Otherton']);
  const without = Geocoder.load(dir);
  const [dry, dryBeside] = [await without.reverseGeocode(10.5, 20.5), await without.reverseGeocode(10.5, 20.45)];
  writeWater(join(dir, 'water'));
  const geocoder = Geocoder.load(dir);

  const wet = await geocoder.reverseGeocode(10.5, 20.5);

  // Far inside its shore, the location line names it in its landmark's place.
  assert.equal(wet, `${dry.slice(0, -1)},"water":{"name":"Testsee","class":"water","type":"lake","landmark":true}}`);
  assert.equal(JSON.parse(wet).address.country, 'Testland');
  // 33 m inside its shore it is the water alone.
  assert.deepEqual(JSON.parse(await geocoder.reverseGeocode(10.4903, 20.5)).water, { name: 'Testsee', class: 'water', type: 'lake' });
  // Beside the lake in the cell that lists it: the answer without water, byte for byte.
  assert.equal(await geocoder.reverseGeocode(10.5, 20.45), dryBeside);
});

// A point no boundary holds (the open sea; here east of a country whose ring stops short of
// the lake) has an empty address, and keeps the water of the dataset's water dir: far inside
// its shore, with no line to hold its name already, the location line names it.
test('reverse geocoding a point in water outside every boundary finds the water alone', async () => {
  const dir = dataset(['Testville', 'Otherton'], [[10, 20], [10, 20.4], [11, 20.4], [11, 20], [10, 20]]);
  const dry = await Geocoder.load(dir).reverseGeocode(10.5, 20.5);
  writeWater(join(dir, 'water'));

  const wet = await Geocoder.load(dir).reverseGeocode(10.5, 20.5);

  assert.equal(dry, '{"licence":"Data © OpenStreetMap contributors, ODbL 1.0. http://osm.org/copyright","address":{}}');
  assert.equal(wet, '{"licence":"Data © OpenStreetMap contributors, ODbL 1.0. http://osm.org/copyright","address":{},"water":{"name":"Testsee","class":"water","type":"lake","landmark":true}}');
});

test('reverse geocoding off the globe finds nothing', async () => {
  const geocoder = Geocoder.load(dataset(['Testville', 'Otherton']));

  for (const [lat, lng] of [[NaN, 20.5], [10.5, NaN], [Infinity, 20.5], [10.5, -Infinity], [90.5, 20.5], [-91, 20.5], [10.5, 180.5], [10.5, -181], [10.5, 380.5]]) {
    assert.equal(await geocoder.reverseGeocode(lat, lng), '{}', `(${lat}, ${lng})`);
  }
});

test('reverse geocoding the edges of the globe looks them up', async () => {
  const geocoder = Geocoder.load(dataset(['Testville', 'Otherton']));

  // The dataset's one admin cell is far from the poles, so a lookup finds an empty address, with
  // the licence every answer carries.
  for (const [lat, lng] of [[90, 180], [-90, -180]]) {
    assert.equal(await geocoder.reverseGeocode(lat, lng), '{"licence":"Data © OpenStreetMap contributors, ODbL 1.0. http://osm.org/copyright","address":{}}', `(${lat}, ${lng})`);
  }
});

const names = async (geocoder, query) => JSON.parse(await geocoder.searchPlaces(query)).map((r) => r.name);

test('a missing index is built on the device', async () => {
  const geocoder = Geocoder.load(dataset(['Testville', 'Otherton']));

  assert.equal(await geocoder.openPlaceSearch(), 'built');

  assert.deepEqual(await names(geocoder, 'testville'), ['Testville']);
});

test('the selected name tier supplies aliases to an index built on the device', async () => {
  const dir = dataset(['Testville', 'Otherton']);
  const tags = (bundle) => fcc4([Buffer.from(bundle)]);
  const tier = join(dir, 'strings_tags_core.bin');
  writeFileSync(tier, tags('name:en\x1fEnglishville\x1eref\x1fTV42'));
  // Row 1 holds id 0. Row 0 has no tag values.
  const mask = Buffer.alloc(8);
  mask.writeBigUInt64LE(2n);
  writeFileSync(join(dir, 'place_tags.bin'), Buffer.concat([
    Buffer.from([2]), mask, Buffer.from([0]), u32(0), Buffer.from([0]), u32(0), u32(2), Buffer.from('STG1'),
  ]));

  const en = Geocoder.load(dir);
  assert.equal(await en.openPlaceSearch(), 'built');
  assert.deepEqual(await names(en, 'Englishville'), ['Testville']);
  assert.deepEqual(await names(en, 'Altville'), []);
  assert.deepEqual(await names(en, 'TV42'), ['Testville']);

  writeFileSync(tier + '.new', tags('alt_name\x1fAltville\x1ename:en\x1fEnglishville\x1eref\x1fTV42'));
  renameSync(tier + '.new', tier);
  const all = Geocoder.load(dir);
  assert.equal(await all.openPlaceSearch(), 'built');
  assert.deepEqual(await names(all, 'Englishville'), ['Testville']);
  assert.deepEqual(await names(all, 'Altville'), ['Testville']);
  assert.deepEqual(await names(all, 'Testville'), ['Testville']);
});

test('an index shipped for these files is used as is', async () => {
  const ci = dataset(['Testville', 'Otherton']);
  await Geocoder.load(ci).openPlaceSearch();
  const dir = dataset(['Testville', 'Otherton']);
  cpSync(join(ci, 'search'), join(dir, 'search'), { recursive: true });
  const geocoder = Geocoder.load(dir);

  assert.equal(await geocoder.openPlaceSearch(), 'current');

  assert.deepEqual(await names(geocoder, 'otherton'), ['Otherton']);
});

test('an index shipped for these files is used as is beside a water dir', async () => {
  const ci = dataset(['Testville', 'Otherton']);
  await Geocoder.load(ci).openPlaceSearch();
  const dir = dataset(['Testville', 'Otherton']);
  cpSync(join(ci, 'search'), join(dir, 'search'), { recursive: true });
  writeWater(join(dir, 'water'));
  const geocoder = Geocoder.load(dir);

  assert.equal(await geocoder.openPlaceSearch(), 'current');

  assert.deepEqual(await names(geocoder, 'otherton'), ['Otherton']);
});

test('an index shipped for other files is rebuilt', async () => {
  const ci = dataset(['Testville', 'Otherton']);
  await Geocoder.load(ci).openPlaceSearch();
  const dir = dataset(['Nestville', 'Otherton']);
  cpSync(join(ci, 'search'), join(dir, 'search'), { recursive: true });
  const geocoder = Geocoder.load(dir);

  assert.equal(await geocoder.openPlaceSearch(), 'built');

  assert.deepEqual(await names(geocoder, 'nestville'), ['Nestville']);
  assert.deepEqual(await names(geocoder, 'testville'), []);
});

test('an index in another dir is built there', async () => {
  const dir = dataset(['Testville', 'Otherton']);
  const indexDir = join(root, 'elsewhere', 'search');
  const geocoder = Geocoder.load(dir);

  assert.equal(await geocoder.openPlaceSearch({ indexDir }), 'built');
  assert.equal(await Geocoder.load(dir).openPlaceSearch({ indexDir }), 'current');

  assert.deepEqual(await names(geocoder, 'otherton'), ['Otherton']);
});

test('files replaced under a loaded geocoder are refused', async () => {
  const dir = dataset(['Testville', 'Otherton']);
  const geocoder = Geocoder.load(dir);
  writeDataset(dir, ['Nestville', 'Otherton']);

  await assert.rejects(geocoder.openPlaceSearch(), /changed since it was loaded/);

  const patched = Geocoder.load(dir);
  assert.equal(await patched.openPlaceSearch(), 'built');
  assert.deepEqual(await names(patched, 'nestville'), ['Nestville']);
});

test('place search opens the full profile only over the full index the dataset downloaded', async () => {
  const dir = dataset(['Testville', 'Otherton']);
  const geocoder = Geocoder.load(dir);

  await assert.rejects(geocoder.openPlaceSearch({ profile: 'full' }),
    /full-search holds no full place search index; the everything selection downloads one/);
  assert.ok(!readdirSync(dir).includes('full-search'));
  assert.throws(() => geocoder.openPlaceSearch({ profile: 'hosted' }), /Unknown profile: hosted/);
  assert.throws(() => geocoder.searchPlaces('testville'), /Place search is not open/);
  assert.equal(await geocoder.openPlaceSearch({ profile: 'immich' }), 'built');

  assert.deepEqual(await names(geocoder, 'testville'), ['Testville']);
});

test('a search limit outside 1 to 50 is refused', async () => {
  const geocoder = Geocoder.load(dataset(['Testville', 'Otherton']));
  await geocoder.openPlaceSearch();

  for (const limit of [0, 51]) {
    await assert.rejects(geocoder.searchPlaces('testville', limit), /Limit out of range/, `${limit}`);
  }
  assert.equal(JSON.parse(await geocoder.searchPlaces('testville', 50)).length, 1);
});

test('place search opens all installed continents and merges overlapping results', async () => {
  const dir = mkdtempSync(join(root, 'continents-'));
  const indexDir = mkdtempSync(join(root, 'continent-search-'));
  cpSync(dataset(['Testville', 'Testland']), join(dir, 'europe'), { recursive: true });
  cpSync(dataset(['Testville', 'Testford']), join(dir, 'asia'), { recursive: true });
  const geocoder = Geocoder.load(dir);

  assert.equal(await geocoder.openPlaceSearch({ indexDir, threads: 2 }), 'built');
  assert.deepEqual(readdirSync(indexDir).sort(), ['asia', 'europe']);
  assert.deepEqual(await names(geocoder, 'testville'), ['Testville']);
  assert.deepEqual((await names(geocoder, 'test')).sort(), ['Testford', 'Testland', 'Testville']);
  assert.equal(await Geocoder.load(dir).openPlaceSearch({ indexDir }), 'current');

  writeDataset(join(dir, 'asia'), ['Testville', 'Testwood']);
  await assert.rejects(geocoder.openPlaceSearch({ indexDir }), /changed since it was loaded/);
  assert.deepEqual(await names(geocoder, 'testford'), ['Testford']);
  const patched = Geocoder.load(dir);
  assert.equal(await patched.openPlaceSearch({ indexDir }), 'built');
  assert.deepEqual(await names(patched, 'testwood'), ['Testwood']);
});

test('place search options validate and reach the engine', async () => {
  const geocoder = Geocoder.load(dataset(['Testville', 'Otherton']));
  assert.throws(() => geocoder.openPlaceSearch({ threads: 0 }), /Invalid threads/);
  await geocoder.openPlaceSearch({ threads: 1 });
  assert.equal(await geocoder.searchPlaces('testville', undefined, {}), await geocoder.searchPlaces('testville'));

  for (const [options, error] of [
    [{ lang: 'de' }, /Option not supported: langs/],
    [{ lat: 0, lon: 0, zoom: 0 }, /Option not supported: bias/],
    [{ bbox: [0, 0, 1, 1] }, /Option not supported: viewbox/],
    [{ countrycodes: 'de,US' }, /Option not supported: countries/],
    [{ layer: 'address,poi' }, /Option not supported: layers/],
    [{ lang: 'de;q=x' }, /Invalid lang/],
    [{ lat: 0 }, /lat and lon must be given together/],
    [{ lon: 181, lat: 0 }, /Invalid lat or lon/],
    [{ zoom: 10 }, /Location bias needs lat and lon/],
    [{ zoom: 1.5, lat: 0, lon: 0 }, /Invalid zoom/],
    [{ bbox: [0, 0, 1] }, /Invalid bbox/],
    [{ countrycodes: 'deu' }, /Invalid countrycodes/],
    [{ layer: 'house' }, /Unknown layer: house/],
  ]) {
    await assert.rejects(async () => geocoder.searchPlaces('testville', 10, options), error);
  }
});

test('a search build reports a memory budget that exceeds addressable bytes', async () => {
  const index = Geocoder.load(dataset(['Testville']));
  try {
    await assert.rejects(index.openPlaceSearch({ buildMemoryMb: 2 ** 53 }), /sort budget.*addressable/i);
  } finally {
    await index.close();
  }
});

test('a dataset holding the chain files searches with the immich-profile core', async () => {
  const dir = writeChains(dataset(['Testville', 'Otherton']));
  const geocoder = Geocoder.load(dir);

  assert.equal(await geocoder.openPlaceSearch(), 'built');

  assert.ok(readdirSync(join(dir, 'search')).includes('core.ent'));
  assert.deepEqual(await names(geocoder, 'testville'), ['Testville']);
  // The core honours the options the format 3 index rejects: the place's own country keeps it.
  const [testville] = JSON.parse(await geocoder.searchPlaces('testville'));
  assert.deepEqual(Object.keys(testville).sort(),
    ['admin1name', 'admin2name', 'country', 'country_code', 'latitude', 'longitude', 'name', 'type']);
  const inCountry = await geocoder.searchPlaces('testville', 10, { countrycodes: testville.country_code });
  assert.deepEqual(JSON.parse(inCountry).map((r) => r.name), ['Testville']);
  assert.equal(await geocoder.searchPlaces('testville', 10, { countrycodes: 'de' }), '[]');
  await assert.rejects(geocoder.searchPlaces('testville', 51), /Limit out of range/);
  assert.equal(await Geocoder.load(dir).openPlaceSearch(), 'current');
});

test('a core shipped for these files is used as is, and one shipped for other files rebuilt', async () => {
  const ci = writeChains(dataset(['Testville', 'Otherton']));
  await Geocoder.load(ci).openPlaceSearch();
  const same = writeChains(dataset(['Testville', 'Otherton']));
  cpSync(join(ci, 'search'), join(same, 'search'), { recursive: true });
  const other = writeChains(dataset(['Nestville', 'Otherton']));
  cpSync(join(ci, 'search'), join(other, 'search'), { recursive: true });

  assert.equal(await Geocoder.load(same).openPlaceSearch(), 'current');
  const patched = Geocoder.load(other);
  assert.equal(await patched.openPlaceSearch(), 'built');

  assert.deepEqual(await names(patched, 'nestville'), ['Nestville']);
  assert.deepEqual(await names(patched, 'testville'), []);
});

test('search before opening is refused', () => {
  const geocoder = Geocoder.load(dataset(['Testville', 'Otherton']));

  assert.throws(() => geocoder.searchPlaces('testville'), /Place search is not open/);
});

// --- transport units ---

const u64 = (v) => { const b = Buffer.alloc(8); b.writeBigUInt64LE(BigInt(v)); return b; };
const sha256 = (b) => createHash('sha256').update(b).digest('hex');
// A unit as published: its stream through zstd.
const published = (stream) => execFileSync('zstd', ['-q', '-c'], { input: stream });

// The golden units of geocoder/testdata/transport_units.tsv, a kind each: { kind, members: [[name,
// bytes]], stream }.
function goldenUnits() {
  const rows = readFileSync(join(here, '../../testdata/transport_units.tsv'), 'utf8').split('\n').filter((l) => l && !l.startsWith('#')).slice(1);
  return rows.map((row) => {
    const [, kind, , members, unit] = row.split('\t');
    const hex = (h) => Buffer.from(h === '-' ? '' : h, 'hex');
    return { kind, members: members.split(';').map((m) => [m.split(':')[0], hex(m.split(':')[1])]), stream: hex(unit) };
  });
}

// A polygons unit (server/src/transport.rs, transport version 8) of admin_polygons.bin and
// admin_ring_index.bin of these records, each [ring block length, name, area, triple] (the triple
// as 4 bytes): the header, one chunk of a row a record, each field raw (R) in a column of its own,
// and no tail. Decode gives the codes and writes the table and the ring index.
function polygonsUnit(records, sizes) {
  const members = ['admin_polygons.bin', 'admin_ring_index.bin'];
  const head = Buffer.concat([Buffer.from('GTT1'), u32(8), Buffer.from([5, 2]),
    ...members.map((m, i) => Buffer.concat([Buffer.from([m.length]), Buffer.from(m), u64(sizes[i])]))]);
  const cols = [
    Buffer.concat(records.map((r) => u32(r[0]))), Buffer.concat(records.map((r) => u32(r[1]))), Buffer.concat(records.map((r) => f32(r[2]))),
    Buffer.concat(records.map((r) => r[3].subarray(0, 2))), Buffer.concat(records.map((r) => r[3].subarray(2, 3))),
    Buffer.concat(records.map((r) => r[3].subarray(3, 4))),
  ];
  const chunk = Buffer.concat([u32(records.length), ...cols.map((c) => Buffer.concat([Buffer.from('R'), u32(c.length)])), ...cols]);
  return Buffer.concat([head, chunk, u32(0), u32(0)]);
}

// Streams `unit` into a decoder for `dir` and `files` in chunks of `step` bytes, then finishes it.
async function decodeInto(dir, files, unit, step = 7) {
  const decoder = createTransportDecoder(dir, files);
  for (let at = 0; at < unit.length; at += step) await decoder.write(unit.subarray(at, at + step));
  return decoder.finish();
}

const filesOf = (members) => members.map(([name, bytes]) => ({ name, sha256: sha256(bytes) }));
const held = (dir) => Object.fromEntries(readdirSync(dir).sort().map((n) => [n, readFileSync(join(dir, n)).toString('hex')]));

test('a unit streamed into its decoder becomes its files', async () => {
  const units = goldenUnits();
  assert.deepEqual(units.map((u) => u.kind), ['places', 'pois', 'arcs', 'cols', 'polygons']);
  for (const { kind, members, stream } of units) {
    const dir = mkdtempSync(join(root, `unit-${kind}-`));

    assert.deepEqual(await decodeInto(dir, filesOf(members).reverse(), published(stream)), members.map(([name]) => name), kind);

    assert.deepEqual(held(dir), Object.fromEntries(members.map(([n, b]) => [n, b.toString('hex')]).sort()), kind);
  }
});

test('a geocoder loads a dataset whose files came through a unit', async () => {
  const dir = dataset(['Testville', 'Otherton']);
  const files = ['admin_polygons.bin', 'admin_ring_index.bin'].map((n) => [n, readFileSync(join(dir, n))]);
  for (const [n] of files) rmSync(join(dir, n));
  // The country's record, as writeDataset gives it: its ring block of two bytes.
  const [polygons] = files[0];
  const record = readFileSync(join(dir, 'admin_rings.bin')).length;
  const unit = polygonsUnit([[record, files[0][1].readUInt32LE(0), files[0][1].readFloatLE(4), files[0][1].subarray(10, 14)]],
    files.map(([, b]) => b.length));

  await decodeInto(dir, filesOf(files), published(unit), 5);

  for (const [n, b] of files) assert.deepEqual(readFileSync(join(dir, n)), b, n);
  assert.equal(polygons, 'admin_polygons.bin');
  assert.equal(JSON.parse(await Geocoder.load(dir).reverseGeocode(10.5, 20.5)).address.country, 'Testland');
});

test('a unit cut short, of another sha256 or of files not named leaves the dir as it was', async () => {
  const { members, stream } = goldenUnits()[0];
  const unit = published(stream);
  const dir = mkdtempSync(join(root, 'refused-'));
  for (const [name] of members) writeFileSync(join(dir, name), 'an older build\'s');
  const before = held(dir);
  const files = filesOf(members);

  await assert.rejects(decodeInto(dir, files, unit.subarray(0, unit.length - 5)));
  assert.deepEqual(held(dir), before);
  const wrong = files.map((f) => (f.name === 'place_nodes.bin' ? { ...f, sha256: '0'.repeat(64) } : f));
  await assert.rejects(decodeInto(dir, wrong, unit), /place_nodes\.bin's sha256 is [0-9a-f]{64}, not 0{64}/);
  assert.deepEqual(held(dir), before);
  await assert.rejects(decodeInto(dir, files.slice(1), unit), /place_cells\.bin is no file this unit is to hold/);
  assert.deepEqual(held(dir), before);
  await assert.rejects(decodeInto(dir, [...files, { name: 'poi_records.bin', sha256: '0'.repeat(64) }], unit), /the unit lacks poi_records\.bin/);
  assert.deepEqual(held(dir), before);
});

test('a decoder takes one write at a time and none after its finish', async () => {
  const { members, stream } = goldenUnits()[3];
  const unit = published(stream);
  const decoder = createTransportDecoder(mkdtempSync(join(root, 'once-')), filesOf(members));
  const first = decoder.write(unit.subarray(0, 3));

  assert.throws(() => decoder.write(unit.subarray(3)), /A write is still running/);
  await first;
  await decoder.write(unit.subarray(3));
  await decoder.finish();
  assert.throws(() => decoder.write(unit), /finished/);
  assert.throws(() => decoder.finish(), /finished/);
});

test('the asynchronous handle drains queries and exposes dataset provenance', async () => {
  const dir = dataset(['Testville', 'Otherton']);
  const selection = {
    region: 'oceania',
    mode: 'admin',
    quality: 'exact',
    poi_tier: 'none',
    water: 'none',
    names: 'en',
  };
  const stamp = { buildDate: '2026-12-01', buildVersion: 3, patchVersion: 4, preset: 'cities', selection };
  const builder = await api.open(dir);
  await builder.openPlaceSearch();
  await builder.close();
  const files = Object.fromEntries(readdirSync(dir, {withFileTypes:true}).filter(f => f.isFile()).map(f => {
    const bytes = readFileSync(join(dir, f.name));
    return [f.name, {size:bytes.length,sha256:sha256(bytes)}];
  }));
  writeFileSync(join(dir, '.generation.json'), JSON.stringify({ ...stamp, files, sources: {} }));
  const handle = await api.open(dir);
  assert.deepEqual(handle.info(), { ...stamp, regions: ['oceania'], searchEngine: 'v2', hasWater: false });
  assert.equal(handle.credits()[0].id, 'osm');
  await handle.openPlaceSearch({ build: 'ifStale' });
  let settled = 0;
  const admitted = [
    ...Array.from({ length: 16 }, () => handle.reverse(10.2, 20.5)),
    handle.searchPlaces('Testville'),
    handle.openPlaceSearch({ build: 'never' }),
  ];
  const calls = admitted.map((call) =>
    call.then((answer) => {
      settled++;
      return answer;
    }),
  );
  const closing = handle.close();
  assert.throws(() => handle.info(), /closed/);
  assert.throws(() => handle.reverseGeocode(10.2, 20.5), /closed/);
  await closing;
  assert.equal(settled, calls.length);
  const answers = await Promise.all(calls);
  assert.equal(answers[0].address.town, 'Testville');
  // The town's fixture cell has no country. Immich only displays a settlement with a country.
  assert.equal(api.immichLine(answers[0]).city, null);
  assert.equal(api.immichLine({ address: { ...answers[0].address, country: 'Testland' } }).city, 'Testville');
  assert.throws(() => api.immichLine({ address: { town: 23 } }));
  assert.equal(api.immichLine({ address: { country: 'Testland', newField: true } }).country, 'Testland');
  await handle.close();
  await assert.rejects(api.open(join(root, 'absent')));
  writeFileSync(join(dir, '.generation.json'), 'invalid');
  await assert.rejects(api.open(dir));
});

test('info reports the engines and water in the loaded regions', async () => {
  const dir = mkdtempSync(join(root, 'info-'));
  const asia = join(dir, 'asia');
  cpSync(dataset(['Testville', 'Testland']), join(dir, 'europe'), { recursive: true });
  cpSync(dataset(['Testville', 'Testford']), asia, { recursive: true });
  writeChains(asia);
  writeWater(join(asia, 'water'));
  const handle = await api.open(dir);
  const info = handle.info();
  assert.equal(info.buildDate, null);
  assert.equal(info.searchEngine, 'mixed');
  assert.deepEqual(info.regions.sort(), ['asia', 'europe']);
  assert.equal(info.hasWater, true);
  await handle.close();
});

test('a serving handle refuses a missing or stale search index without changing its files', async () => {
  for (const core of [true, false]) {
    const dir = dataset(['Testville', 'Otherton']);
    if (core) writeChains(dir);
    const handle = await api.open(dir);
    await assert.rejects(handle.openPlaceSearch({ build: 'never' }), /stale|missing/);
    assert.ok(!readdirSync(dir).includes('search'));
    assert.equal(await handle.openPlaceSearch({ build: 'ifStale' }), 'built');
    const twin = dataset(['Testville', 'Otherton']);
    if (core) writeChains(twin);
    const defaultBuild = await api.open(twin);
    assert.equal(await defaultBuild.openPlaceSearch(), 'built');
    const searchTree = dir => Object.fromEntries(readdirSync(join(dir, 'search'), {withFileTypes:true})
      .filter(f => f.isFile()).map(f => [f.name, sha256(readFileSync(join(dir, 'search', f.name)))]));
    assert.deepEqual(searchTree(twin), searchTree(dir));
    await defaultBuild.close();
    const meta = JSON.parse(readFileSync(join(dir, 'search', 'search_meta.json'), 'utf8'));
    assert.equal(core ? meta.core.wall_s : meta.places, undefined);
    assert.ok(!readdirSync(join(dir, 'search')).includes('dataset_hashes.json'));
    assert.equal(await handle.openPlaceSearch({ build: 'never' }), 'current');
    const other = dataset(['Nestville', 'Otherton']);
    if (core) writeChains(other);
    cpSync(join(dir, 'search'), join(other, 'search'), { recursive: true });
    const next = await api.open(other);
    await assert.rejects(next.openPlaceSearch({ build: 'never' }), /stale/);
    assert.throws(() => next.openPlaceSearch({ build: 'sometimes' }), /build/);
    await next.close();
    await handle.close();
  }
});

test('immutable v2 and v3 opens use the verified digest and check the file length', async () => {
  for (const core of [false, true]) {
    const dir = dataset(['Testville', 'Otherton']);
    if (core) writeChains(dir);
    const h = await api.open(dir);
    await h.openPlaceSearch();
    await h.close();
    const files = Object.fromEntries(readdirSync(dir, {withFileTypes:true}).filter(f => f.isFile()).map(f => {
      const bytes = readFileSync(join(dir, f.name));
      return [f.name, {size:bytes.length,sha256:sha256(bytes)}];
    }));
    const stamp = {buildDate:'2026-12-03',buildVersion:3,patchVersion:4,preset:'cities',
      selection:{region:'test',mode:'admin',quality:'exact',poi_tier:'none',water:'none',names:'en'},sources:{},files};
    const name = 'strings_core.bin';
    const digest = files[name].sha256;
    const openStamped = async () => {
      writeFileSync(join(dir, '.generation.json'), JSON.stringify(stamp));
      const handle = await api.open(dir);
      try { return await handle.openPlaceSearch({build:'never'}); } finally { await handle.close(); }
    };
    assert.equal(await openStamped(), 'current');
    files[name].sha256 = '0'.repeat(64);
    await assert.rejects(openStamped(), /stale/);
    files[name].sha256 = digest;
    files[name].size++;
    await assert.rejects(openStamped(), /size/);
    delete files[name];
    await assert.rejects(openStamped(), /unverified/);
  }
});

test('a stamped dataset builds its index only into an indexDir outside it', async () => {
  for (const core of [false, true]) {
    const dir = dataset(['Testville', 'Otherton']);
    if (core) writeChains(dir);
    const files = Object.fromEntries(readdirSync(dir, {withFileTypes:true}).filter(f => f.isFile()).map(f => {
      const bytes = readFileSync(join(dir, f.name));
      return [f.name, {size:bytes.length,sha256:sha256(bytes)}];
    }));
    writeFileSync(join(dir, '.generation.json'), JSON.stringify({buildDate:'2026-12-03',buildVersion:3,patchVersion:4,preset:'cities',
      selection:{region:'test',mode:'admin',quality:'exact',poi_tier:'none',water:'none',names:'en'},sources:{},files}));
    const tree = () => readdirSync(dir, { recursive: true }).sort();
    const before = tree();
    const handle = await api.open(dir);
    // Its own search dir, by default or named: nothing is written into the immutable generation.
    for (const options of [{}, { indexDir: join(dir, 'search') }, { indexDir: join(dir, 'a', 'b') }]) {
      await assert.rejects(handle.openPlaceSearch({ build: 'ifStale', ...options }), /missing search index/);
    }
    assert.deepEqual(tree(), before);
    const indexDir = join(mkdtempSync(join(root, 'stamped-index-')), 'search');
    assert.equal(await handle.openPlaceSearch({ build: 'ifStale', indexDir }), 'built');
    assert.match(await handle.searchPlaces('Testville'), /Testville/);
    await handle.close();
    const again = await api.open(dir);
    assert.equal(await again.openPlaceSearch({ build: 'ifStale', indexDir }), 'current');
    assert.equal(await again.openPlaceSearch({ build: 'never', indexDir }), 'current');
    await again.close();
    assert.deepEqual(tree(), before);
  }
});

// Holds `dir` exclusively as a build does (flock(1), the lock on flock's own descriptor), until release() ends it.
async function holdLike(dir) {
  const holder = spawn('flock', ['-o', '-x', dir, 'cat'], { stdio: ['pipe', 'ignore', 'ignore'] });
  while (spawnSync('flock', ['-n', '-s', dir, 'true']).status === 0) await new Promise((r) => setTimeout(r, 10));
  return { release: async () => { holder.stdin.end(); await once(holder, 'exit'); } };
}

// holdLike needs util-linux flock, so the test runs on Linux only. The open races a 5 s timer, so
// a read-only open that waits on the held dir fails the test instead of hanging it, and the lock
// is released whatever the outcome.
test('a never open while a build holds the index dir rejects at once', { skip: process.platform !== 'linux' }, async () => {
  for (const core of [false, true]) {
    const dir = dataset(['Testville', 'Otherton']);
    if (core) writeChains(dir);
    const handle = await api.open(dir);
    assert.equal(await handle.openPlaceSearch(), 'built');
    const build = await holdLike(join(dir, 'search'));
    let timer;
    try {
      const started = performance.now();
      const waited = new Promise((_, reject) => {
        timer = setTimeout(() => reject(new Error('the open waited on the build')), 5000);
      });
      await assert.rejects(Promise.race([handle.openPlaceSearch({ build: 'never' }), waited]), /search index is being built/);
      assert.ok(performance.now() - started < 1000, `${performance.now() - started} ms`);
    } finally {
      clearTimeout(timer);
      await build.release();
    }
    assert.equal(await handle.openPlaceSearch({ build: 'never' }), 'current');
    await handle.close();
  }
});

test('a background place search build runs at idle priority and builds the same index', { skip: process.platform !== 'linux' }, async () => {
  // Field 19 of /proc's stat (after the parenthesised name) is the nice value. A process already at nice 19 shows
  // no change, so only the index is compared there.
  const nice = (stat) => Number(stat.slice(stat.lastIndexOf(')') + 2).split(' ')[16]);
  const observable = nice(readFileSync('/proc/self/stat', 'utf8')) !== 19;
  const idle = () => readdirSync('/proc/self/task').filter((tid) => {
    try {
      return nice(readFileSync(`/proc/self/task/${tid}/stat`, 'utf8')) === 19;
    } catch {
      return false;
    }
  }).length;
  const indexes = [];
  for (const background of [false, true]) {
    const dir = dataset(['Testville', 'Otherton']);
    const indexDir = join(dir, 'search');
    mkdirSync(indexDir);
    // The open waits on its own thread, its priority already set, while the dir is held.
    const lock = await holdLike(indexDir);
    const handle = await api.open(dir);
    const opening = handle.openPlaceSearch({ background });
    // Released before any assert: a build left waiting on the held dir would keep the test process alive.
    let seen = 0;
    try {
      for (let i = 0; observable && i < 50 && seen === 0; i++) {
        await new Promise((r) => setTimeout(r, 10));
        seen = idle();
      }
    } finally {
      await lock.release();
    }
    assert.equal(await opening, 'built');
    assert.match(await handle.searchPlaces('Testville'), /Testville/);
    await handle.close();
    if (observable) assert.equal(seen, background ? 1 : 0);
    indexes.push(Object.fromEntries(readdirSync(indexDir, { withFileTypes: true }).filter((f) => f.isFile())
      .map((f) => [f.name, sha256(readFileSync(join(indexDir, f.name)))])));
  }
  assert.deepEqual(indexes[1], indexes[0]);
});

test('cancelling an outstanding transport write drains the decoder and discards the unit', async () => {
  const { members, stream } = goldenUnits()[0];
  const dir = mkdtempSync(join(root, 'cancel-'));
  const decoder = createTransportDecoder(dir, filesOf(members));
  const write = decoder.write(published(stream));
  const cancelled = decoder.cancel();
  await Promise.allSettled([write]);
  await cancelled;
  assert.deepEqual(readdirSync(dir), []);
  assert.throws(() => decoder.finish(), /finished/);
});

test('a rejected decoder write lets the child exit normally', () => {
  const dir = mkdtempSync(join(root, 'exit-'));
  const child = `
    const assert = require('node:assert/strict');
    const [library, dir] = process.argv.slice(1);
    const addon = { exports: {} };
    process.dlopen(addon, library);
    const { createTransportDecoder } = addon.exports.geocoder ?? addon.exports;
    const decoder = createTransportDecoder(dir, []);
    decoder.cancel().then(() => assert.throws(() => decoder.write(Buffer.alloc(0)), /finished/));
  `;
  execFileSync(process.execPath, ['-e', child, library, dir], { timeout: 5000 });
});

test('a resolved fresh install verifies, smoke tests and publishes before serving', async (t) => {
  const source = mkdtempSync(join(root, 'install-'));
  const parts = join(source, 'parts'),
    region = 'oceania',
    variant = join(parts, region, 'admin');
  mkdirSync(variant, { recursive: true });
  writeDataset(variant, ['Testville', 'Otherton']);
  const paths = readdirSync(variant).map((name) => region + '/admin/' + name);
  const files = Object.fromEntries(
    paths.map((path) => {
      const data = readFileSync(join(parts, path));
      return [path, { sha256: sha256(data), size_raw: data.length, size_zst: data.length }];
    }),
  );
  const selection = { region, mode: 'admin', quality: 'exact', poi_tier: 'none', water: 'none', names: 'en' };
  const stamp = { buildDate: '2026-12-03', buildVersion: 3, patchVersion: 4, preset: 'custom', selection };
  const manifest = {
    build: { date: stamp.buildDate, version: 3, patch_version: 4 },
    files,
    components: {
      'mode.admin': { files: paths },
      'quality.exact': {},
      'poi_tier.none': {},
      'water.none': {},
      'names.en': {},
    },
  };
  const resolved = api.resolveFiles(manifest, selection, false);
  assert.equal(Object.keys(resolved.files).length, paths.length);
  assert.throws(() => api.resolveFiles(manifest, { ...selection, mode: 'bad' }, false));
  const latest = { latest: stamp.buildDate, oldest_patches: stamp.buildDate, build_version: 3, patch_version: 4 };
  const request = {
    latest,
    builds: { [latest.latest]: { manifest } },
    local: null,
    wanted: selection,
    searchBytes: 10,
    searchScratch: 11,
  };
  assert.equal(api.planUpdate(request).kind, 'fresh');
  assert.throws(() => api.planUpdate({ ...request, builds: {} }));
  const staging = join(source, 'staging', 'next');
  mkdirSync(dirname(staging));
  await api.assemble(parts, staging, resolved);
  await assert.rejects(api.assemble(parts, staging, resolved));
  assert.equal(
    (await api.verifyFiles(staging, resolved))['admin_cells.bin'],
    files[region + '/admin/admin_cells.bin'].sha256,
  );
  const broken = structuredClone(resolved);
  broken.files['admin_cells.bin'].sha256 = '0'.repeat(64);
  await assert.rejects(api.verifyFiles(staging, broken), /mismatch/);
  const probe = { landLat: 10.5, landLon: 20.5, oceanLat: 0, oceanLon: 0, query: 'Testville' };
  await assert.rejects(api.publish(source, staging, 'day', stamp, manifest, false, probe, []), /missing/);
  await assert.rejects(
    api.publish(source, staging, 'day', stamp, manifest, false, { ...probe, oceanLat: 100 }, []),
    /invalid smoke/,
  );
  const h = await api.open(staging);
  await h.openPlaceSearch({ build: 'ifStale' });
  await h.close();
  await assert.rejects(api.publish(source, staging, 'day', stamp, manifest, false, { ...probe, landLat: 0 }, []), /smoke/);
  await assert.rejects(
    api.publish(source, staging, 'day', stamp, manifest, false, { ...probe, query: 'ZZZmissing' }, []),
    /smoke/,
  );
  await api.publish(source, staging, 'day', stamp, manifest, false, probe, []);
  assert.equal(readFileSync(join(source, 'current'), 'utf8'), 'day\n');
  const installed = join(source, 'generations', 'day');
  const base = join(source, 'base');
  await api.preparePatchBase(installed, base);
  assert.deepEqual(readFileSync(join(base, paths[0])), readFileSync(join(parts, paths[0])));
  const serving = await api.open(installed);
  assert.equal(await serving.openPlaceSearch({ build: 'never' }), 'current');
  assert.equal(await serving.openPlaceSearch(), 'current');
  await api.verifyFiles(installed, resolved);
  assert.equal(serving.info().buildDate, stamp.buildDate);
  await serving.close();

  await t.test('dataset calls accept large byte counts as plain numbers', async () => {
    const index = await api.open(installed);
    try {
      for (const bytes of [5 * 2 ** 30, 2 ** 53]) {
        const large = structuredClone(manifest);
        for (const entry of Object.values(large.files)) entry.size_raw = entry.size_zst = 0;
        const file = large.files[paths[0]];
        file.size_raw = file.size_zst = bytes;
        const unit = region + '/admin/large.tt.zst';
        file.unit = unit;
        large.units = { [unit]: { transport_version: 8, size: bytes, files: [paths[0]] } };
        const picked = api.resolveFiles(large, selection, false);
        assert.equal(Object.values(picked.files).find((f) => f.source === paths[0]).size, bytes);
        assert.equal(picked.objects.find((o) => o.files.includes(paths[0])).bytes, bytes);

        // Exercise the transfer and disk totals at the inclusive boundary.
        file.size_raw = 0;
        const sized = { ...request, builds: { [latest.latest]: { manifest: large } }, searchBytes: 0,
          searchScratch: 0, baseCopyBytes: bytes, availableBytes: bytes };
        const patchPath = region + '/admin/patch.gcpatch';
        const previous = '2026-12-02';
        large.build.previous = previous;
        large.patch_raw_sizes = { [patchPath]: bytes };
        large.patch_scratch_sizes = { [patchPath]: bytes };
        const fresh = api.planUpdate(sized);
        assert.equal(fresh.bytes, bytes);
        assert.equal(fresh.disk.total, bytes);
        assert.equal(fresh.disk.shortfall, 0);
        assert.equal((await api.planDailyUpdate(join(source, 'absent'), sized)).disk.transport, bytes);
        assert.equal(api.planUpdate({ ...sized, availableBytes: 8e9 }).disk.shortfall, Math.max(0, bytes - 8e9));

        const patchRequest = { ...sized, latest: { ...latest, oldest_patches: previous },
          local: { ...stamp, buildDate: previous }, baseCopyBytes: 0 };
        const hop = patchRequest.builds[latest.latest];
        hop.checksums = 'a'.repeat(64) + '  ./' + patchPath;
        hop.patchSizes = { [patchPath]: 0 };
        assert.equal(api.planUpdate(patchRequest).disk.intermediate, bytes);
        large.patch_raw_sizes[patchPath] = large.patch_scratch_sizes[patchPath] = 0;
        hop.patchSizes[patchPath] = bytes;
        assert.equal(api.planUpdate(patchRequest).patches[0].bytes, bytes);
        hop.patchSizes[patchPath] = 0;
        assert.equal(api.planUpdate({ ...patchRequest, searchBytes: bytes }).disk.staging, bytes);
        assert.equal(api.planUpdate({ ...patchRequest, searchScratch: bytes }).disk.searchScratch, bytes);

        const expected = structuredClone(resolved);
        expected.objects[0].bytes = bytes;
        const flat = join(source, 'verify-' + bytes);
        await api.assemble(parts, flat, expected);
        assert.equal((await api.verifyFiles(flat, expected))['admin_cells.bin'], files[region + '/admin/admin_cells.bin'].sha256);
        const publication = structuredClone(manifest);
        publication.files[paths[0]].size_zst = bytes;
        await api.publish(source, staging, 'day', stamp, publication, false, probe, []);
        assert.equal(await index.openPlaceSearch({ build: 'never', buildMemoryMb: bytes }), 'current');
      }
    } finally {
      await index.close();
    }
  });

  await t.test('dataset calls reject invalid counts before using them', async () => {
    const index = await api.open(installed);
    try {
      for (const [n, error] of [
        [0.5, /integer|expected u64/i], [-1, /unsigned|nonnegative|non-negative|expected u64/i],
        [-(5 * 2 ** 30), /unsigned|nonnegative|non-negative|expected u64/i],
        [NaN, /finite/i], [Infinity, /finite/i], [-Infinity, /finite/i],
        [2 ** 53 + 2, /2\^53|9007199254740992/], [-(2 ** 53 + 2), /2\^53|9007199254740992/],
      ]) {
        const invalid = structuredClone(manifest);
        invalid.files[paths[0]].size_raw = n;
        const badRequest = { ...request, availableBytes: n };
        const expected = structuredClone(resolved);
        expected.objects[0].bytes = n;
        assert.throws(() => api.resolveFiles(invalid, selection, false), error);
        assert.throws(() => api.planUpdate(badRequest), error);
        await assert.rejects(async () => api.planDailyUpdate(installed, badRequest), error);
        await assert.rejects(async () => api.assemble(parts, join(source, 'invalid-size'), expected), error);
        await assert.rejects(async () => api.verifyFiles(installed, expected), error);
        await assert.rejects(async () => api.publish(source, staging, 'day', stamp, invalid, false, probe, []), error);
        await assert.rejects(async () => index.openPlaceSearch({ build: 'never', buildMemoryMb: n }), error);
      }
      // This sum would round back to 2^53 if converted to a double before checking.
      const zero = structuredClone(manifest);
      for (const entry of Object.values(zero.files)) entry.size_raw = entry.size_zst = 0;
      const overflow = { ...request, builds: { [latest.latest]: { manifest: zero } }, searchBytes: 2 ** 53, searchScratch: 1 };
      assert.throws(() => api.planUpdate(overflow), /2\^53|9007199254740992/);
    } finally {
      await index.close();
    }
  });

  await t.test('the daily check requests a full reinstall after a same-length overwrite', async () => {
    const repairRoot = join(source, 'daily');
    const copy = join(repairRoot, 'generations', 'day');
    const repairStage = join(repairRoot, 'staging', 'repair');
    cpSync(installed, copy, { recursive: true });
    writeFileSync(join(repairRoot, 'current'), 'day\n');
    const daily = { ...request, local: null };
    assert.equal((await api.planDailyUpdate(copy, daily)).kind, 'current');
    await assert.rejects(api.planDailyUpdate(join(copy, '.generation.json'), daily), /cannot audit/);
    const name = join(copy, 'strings_core.bin');
    const damaged = readFileSync(name);
    damaged[damaged.length - 1] ^= 1;
    writeFileSync(name, damaged);
    const reinstall = await api.planDailyUpdate(copy, daily);
    const fresh = api.planUpdate(daily);
    assert.deepEqual(reinstall, { ...fresh, reason: 'integrity' });
    assert.equal(reinstall.kind, 'fresh');
    mkdirSync(dirname(repairStage));
    await api.assemble(parts, repairStage, resolved);
    const index = await api.open(repairStage);
    await index.openPlaceSearch();
    await index.close();
    await api.publish(repairRoot, repairStage, 'replacement', stamp, manifest, false, probe, ['day']);
    assert.equal(readFileSync(join(repairRoot, 'current'), 'utf8'), 'replacement\n');
    assert.equal((await api.planDailyUpdate(join(repairRoot, 'generations', 'replacement'), daily)).kind, 'current');
    assert.deepEqual(readFileSync(name), damaged);
    rmSync(join(copy, '.generation.json'));
    assert.deepEqual(await api.planDailyUpdate(copy, daily), reinstall);
    writeFileSync(join(copy, '.generation.json'), '{');
    assert.deepEqual(await api.planDailyUpdate(copy, daily), reinstall);
  });

  await t.test('a killed publisher resumes a restaged update while the old pointer still serves', { skip: process.platform !== 'linux' }, async () => {
    const restage = async () => {
      await api.assemble(parts, staging, resolved);
      const handle = await api.open(staging);
      await handle.openPlaceSearch();
      await handle.close();
    };
    await restage();
    const shim = join(source, 'kill-publisher.so');
    execFileSync('cc', ['-shared', '-fPIC', join(here, 'kill-publisher.c'), '-ldl', '-o', shim]);
    const args = [source, staging, 'next', stamp, manifest, false, probe, []];
    const child = spawnSync(process.execPath, ['--input-type=module', '-e', `
      const [library, args] = process.argv.slice(1);
      const addon = {exports: {}};
      process.dlopen(addon, library);
      await (addon.exports.geocoder ?? addon.exports).publish(...JSON.parse(args));
    `, library, JSON.stringify(args)], {
      env: { ...process.env, LD_PRELOAD: shim, GEOCODER_KILL_AFTER_RENAME: join(source, 'generations') },
      timeout: 15000,
    });
    assert.equal(child.signal, 'SIGKILL', child.stderr?.toString());
    assert.equal(readFileSync(join(source, 'current'), 'utf8'), 'day\n');
    assert.ok(!existsSync(staging));
    const next = join(source, 'generations/next');
    const inode = statSync(next).ino;
    await restage();
    await api.publish(...args);
    assert.equal(readFileSync(join(source, 'current'), 'utf8'), 'next\n');
    assert.equal(statSync(next).ino, inode);
    assert.ok(!existsSync(staging));
    await api.verifyFiles(next, resolved);
  });

  await t.test('a name retained by a lagging worker cannot be replaced', async () => {
    const retiredRoot = join(source, 'retired-test');
    const retired = join(retiredRoot, 'generations', 'day');
    const candidate = join(retiredRoot, 'staging', 'retry');
    cpSync(installed, retired, { recursive: true });
    cpSync(installed, candidate, { recursive: true });
    writeFileSync(join(retiredRoot, 'current'), 'other-day\n');
    const inode = statSync(retired).ino;
    const nextStamp = { ...stamp, preset: stamp.preset + '-rebuilt' };
    await assert.rejects(
      api.publish(retiredRoot, candidate, 'day', nextStamp, manifest, false, probe, ['day']), /retained/,
    );
    assert.equal(statSync(retired).ino, inode);
    assert.equal(readFileSync(join(retiredRoot, 'current'), 'utf8'), 'other-day\n');
    await assert.rejects(
      api.publish(retiredRoot, candidate, 'unique-name', nextStamp, manifest, false, probe, ['unique-name']), /retained/,
    );
    await api.publish(retiredRoot, candidate, 'unique-name', nextStamp, manifest, false, probe, ['day']);
    assert.equal(statSync(retired).ino, inode);
    assert.equal(readFileSync(join(retiredRoot, 'current'), 'utf8'), 'unique-name\n');
    // A retry of the same publication only reuses the verified directory, even after workers open it.
    const published = join(retiredRoot, 'generations', 'unique-name');
    const activeInode = statSync(published).ino;
    cpSync(published, candidate, { recursive: true });
    await api.publish(retiredRoot, candidate, 'unique-name', nextStamp, manifest, false, probe, ['unique-name']);
    assert.equal(statSync(published).ino, activeInode);
    assert.ok(!existsSync(candidate));
  });
});

function applyInChild(old, patch, out, scratch, threads) {
  const child = `
    const assert = require('node:assert/strict');
    const [library, old, patch, out, scratch, threads] = process.argv.slice(1);
    const addon = { exports: {} };
    process.dlopen(addon, library);
    const { applyPatch } = addon.exports.geocoder ?? addon.exports;
    const options = { scratch, threads: threads === 'true' };
    assert.throws(() => applyPatch(old, patch, out, { ...options, scratch: scratch + String.fromCharCode(0) }));
    applyPatch(old, patch, out, options);
    assert.throws(() => applyPatch(old, patch, out, options), /new patch child/);
  `;
  execFileSync(process.execPath, ['-e', child, library, old, patch, out, scratch, String(threads)], { stdio: 'pipe', encoding: 'utf8' });
}

test('a patch child applies the directory command and propagates a failed patch', () => {
  const dir = mkdtempSync(join(root, 'patch-'));
  const old = join(dir, 'old'),
    delta = join(dir, 'delta'),
    out = join(dir, 'out');
  mkdirSync(old);
  writeFileSync(join(old, 'attribution.json'), '[]\n');
  // geocoder-diff of the old attribution file and "[1]\n", using --identity-slots.
  writeFileSync(
    delta,
    Buffer.from(
      'KLUv/QRoLQUAgoocIZDPZpxz8f//////s1IR47fRY5SNjNIwjPqHDXZJLEJkCnd3DQsJd4f62L+Oraqytlo+qV3S8UftjdcVJU+EPDC7oHZsdsDDr+9ulXER8TAy+6DgqXSu2IhkElFGpNB2AoVK2/a5+HV3qZEaDOeywWQCHagQECvcOXsHwBVqNiBCIyjj//+8G5qzv5R/P4k+Ofe9ffbcd255OKQ0OJN4ukMCmkyd9w==',
      'base64',
    ),
  );
  const run = (patch, output) => applyInChild(old, patch, output, dir, false);
  const broken = join(dir, 'broken');
  const raw = execFileSync('zstd', ['-dc', delta]);
  writeFileSync(broken, execFileSync('zstd', ['-qc'], {input:raw.subarray(0,raw.length-1)}));
  const patchFailed = { status: 1, stderr: /patch failed/ };
  assert.throws(() => run(broken, out), patchFailed);
  assert.ok(!existsSync(out) || readdirSync(out).length === 0);
  run(delta, out);
  assert.equal(readFileSync(join(out, 'attribution.json'), 'utf8'), '[1]\n');
  assert.throws(() => run(join(dir, 'absent'), join(dir, 'failed')), patchFailed);
});

test(
  'an image seed can supply all first-hop patches after its build manifest expires',
  {
    skip: !process.env.GEOCODER_TEST_FIXTURE,
  },
  async () => {
    const builds = join(process.env.GEOCODER_TEST_FIXTURE, 'mirror/builds');
    const seed = join(process.env.GEOCODER_TEST_FIXTURE, 'seed/cities');
    const json = (path) => JSON.parse(readFileSync(path, 'utf8'));
    const latest = json(join(builds, 'latest.json'));
    const day = join(builds, latest.latest);
    const manifest = json(join(day, 'configurations.json'));
    const current = await api.open(seed);
    const local = current.info();
    assert.equal(local.buildDate, latest.previous);
    // The seed ships no place index; Immich builds it on first start outside the read-only seed.
    await assert.rejects(current.openPlaceSearch({ build: 'never' }), /missing search index/);
    const indexDir = join(mkdtempSync(join(root, 'seed-search-')), 'seed-search');
    assert.equal(await current.openPlaceSearch({ build: 'ifStale', indexDir, background: true }), 'built');
    assert.match(await current.searchPlaces('Gamla stan', 1), /Gamla stan/);
    const bundled = manifest.presets.find((p) => p.default);
    assert.equal(bundled.id, 'cities');
    const wanted = api.resolveSelection(manifest, bundled.id, {}, 'immich');
    assert.deepEqual(wanted, local.selection);
    assert.equal(api.stampMatches(local, manifest, bundled.id, {}), true);
    const output = api.resolveFiles(manifest, wanted, false);
    const dirs = [...new Set(Object.values(output.files).map((f) => dirname(f.source)))];
    const patchSizes = Object.fromEntries(
      dirs.map((dir) => {
        const patch = dir + '/patch.gcpatch';
        return [patch, statSync(join(day, patch)).size];
      }),
    );
    const checksums = readFileSync(join(day, 'checksums.sha256'), 'utf8');
    const request = {
      latest,
      builds: { [latest.latest]: { manifest, checksums, patchSizes } },
      local,
      wanted,
      searchBytes: 0,
      searchScratch: 0,
    };
    const update = api.planUpdate(request);
    assert.equal(update.kind, 'patch');
    const work = mkdtempSync(join(root, 'seed-'));
    const old = join(work, 'old'),
      patched = join(work, 'patched');
    await api.preparePatchBase(seed, old);
    for (const patch of update.patches) {
      const dir = dirname(patch.path);
      const delta = join(day, patch.path);
      assert.equal(sha256(readFileSync(delta)), patch.sha256);
      const out = join(patched, dir);
      mkdirSync(out, { recursive: true });
      applyInChild(join(old, dir), delta, out, work, true);
    }
    const flat = join(work, 'flat');
    await api.assemble(patched, flat, output);
    const verified = await api.verifyFiles(flat, output);
    assert.equal(Object.keys(verified).length, Object.keys(output.files).length);
    const seedFiles = await api.verifyFiles(seed, { files: {}, objects: [] });
    assert.equal(seedFiles['seed-manifest.json'], sha256(readFileSync(join(seed, 'seed-manifest.json'))));
    await current.close();
  },
);

function catalogManifest() {
  return JSON.parse(readFileSync(join(here, '../../builder/configurations.template.json'), 'utf8'));
}

test('resolveSelection uses the published audiences, axes and constraints', () => {
  const manifest = catalogManifest();
  const { selections } = manifest.presets.find((p) => p.id === 'cities');
  for (const audience of ['host', 'immich']) {
    assert.deepEqual(api.resolveSelection(manifest, 'cities', { region: 'oceania' }, audience),
      { ...selections, region: 'oceania' });
  }
  assert.equal(api.resolveSelection(manifest, 'cities', {}, 'immich').poi_tier, 'landmarks');
  assert.equal(api.resolveSelection(manifest, 'standard', {}, 'immich').poi_tier, 'major');
  assert.throws(() => api.resolveSelection(manifest, 'cities', { poi_tier: 'none' }, 'immich'), /admin-minimal-needs-landmarks/);
  assert.throws(() => api.resolveSelection(manifest, 'standard', { poi_tier: 'landmarks' }, 'immich'), /landmarks-needs-admin-minimal/);
  assert.throws(() => api.resolveSelection(manifest, 'everything', {}, 'immich'), /unavailable.*everything/i);
  assert.throws(() => api.resolveSelection(manifest, 'cities', { region: 'atlantis' }, 'host'), /region.*atlantis/i);
  assert.throws(() => api.resolveSelection(manifest, 'cities', { quality: 'exact' }, 'immich'), /admin-minimal-needs-simplified/);
  assert.throws(() => api.resolveSelection(manifest, 'cities', {}, 'other'), /audience|immich.*host|host.*immich/i);
});

test('resolveSelection reads update ranges and numeric tier counts from the mirror', () => {
  const manifest = catalogManifest();
  const preset = manifest.presets.find((p) => p.id === 'streets');
  manifest.axes.poi_tier.values.major.count = 123;
  manifest.axes.water.values.major.count = 4;
  assert.deepEqual(api.resolveSelection(manifest, 'streets', {}, 'immich'), preset.selections);
});

test('bad Streets display figures leave Cities resolution and stamp matching usable', () => {
  const manifest = catalogManifest();
  const cities = manifest.presets.find((p) => p.id === 'cities');
  const streets = manifest.presets.find((p) => p.id === 'streets');
  const stamp = { preset: cities.id, selection: cities.selections, buildDate: '2026-12-03', buildVersion: 1, patchVersion: 1 };
  streets.update_estimates.ssd_seconds = [115];
  assert.deepEqual(api.resolveSelection(manifest, 'cities', {}, 'immich'), cities.selections);
  assert.equal(api.stampMatches(stamp, manifest, 'cities', {}), true);
  streets.recommended_memory_bytes = '512 MiB';
  manifest.axes.water.values.major.count = '4';
  manifest.axes.poi_tier.values.major.count_by_region = { europe: -1 };
  assert.deepEqual(api.resolveSelection(manifest, 'cities', {}, 'immich'), cities.selections);
  assert.equal(api.stampMatches(stamp, manifest, 'cities', {}), true);
  assert.deepEqual(api.resolveSelection(manifest, 'streets', {}, 'immich'), streets.selections);
});

test('a display figure no JavaScript number holds is dropped alone, in the catalog and in each build manifest', () => {
  const date = '2026-12-03';
  const latest = { latest: date, oldest_patches: date, build_version: 3, patch_version: 4 };
  const locations = {
    'a search budget row': (m, bad) => { m.search_budgets['planet/no-addresses/simplified/major/all'].search_bytes = bad; },
    'an update estimate': (m, bad) => { m.presets.find((p) => p.id === 'streets').update_estimates.ssd_seconds = [bad, bad]; },
    'a recommended memory': (m, bad) => { m.presets.find((p) => p.id === 'streets').recommended_memory_bytes = bad; },
    'a tier count': (m, bad) => { m.axes.poi_tier.values.major.count = bad; },
    'a regional tier count': (m, bad) => { m.axes.poi_tier.values.major.count_by_region = { europe: bad }; },
  };
  for (const bad of [2 ** 54, JSON.parse('1e400')]) {
    for (const [where, spoil] of Object.entries(locations)) {
      const manifest = catalogManifest();
      const cities = manifest.presets.find((p) => p.id === 'cities');
      manifest.build = { date, version: 3, patch_version: 4 };
      manifest.files = {};
      manifest.search_budgets = {
        'planet/admin-minimal/simplified/landmarks/en': { search_bytes: 20, search_scratch: 35 },
        'planet/no-addresses/simplified/major/all': { search_bytes: 1, search_scratch: 2 },
      };
      spoil(manifest, bad);
      const label = `${where} of ${bad}`;
      const selection = api.resolveSelection(manifest, 'cities', {}, 'immich');
      assert.deepEqual(selection, cities.selections, label);
      const stamp = { preset: 'cities', selection, buildDate: date, buildVersion: 3, patchVersion: 4 };
      assert.equal(api.stampMatches(stamp, manifest, 'cities', {}), true, label);
      assert.deepEqual(api.searchBudget(manifest, selection), { searchBytes: 20, searchScratch: 35 }, label);
      const path = 'test/admin/place_nodes.bin';
      const planned = {
        ...manifest,
        files: { [path]: { sha256: 'a'.repeat(64), size_raw: 0, size_zst: 0 } },
        components: { 'mode.admin': { files: [path] }, 'quality.exact': {}, 'poi_tier.none': {}, 'water.none': {}, 'names.en': {} },
      };
      const wanted = { region: 'test', mode: 'admin', quality: 'exact', poi_tier: 'none', water: 'none', names: 'en' };
      const request = { latest, builds: { [date]: { manifest: planned } }, local: null, wanted, searchBytes: 0, searchScratch: 0 };
      assert.equal(api.planUpdate(request).kind, 'fresh', label);
    }
  }
  // Planner and dataset figures stay exact.
  for (const [bad, error] of [[2 ** 54, /2\^53|9007199254740992/], [JSON.parse('1e400'), /finite/i]]) {
    const manifest = catalogManifest();
    manifest.files = { 'planet/admin/place_nodes.bin': { sha256: 'a'.repeat(64), size_raw: bad, size_zst: 1 } };
    assert.throws(() => api.resolveSelection(manifest, 'cities', {}, 'immich'), error);
  }
});

test('stampMatches detects preset redefinitions and can match a bundled generation offline', () => {
  const manifest = catalogManifest();
  const preset = manifest.presets.find((p) => p.id === 'cities');
  const stamp = { preset: preset.id, selection: { ...preset.selections }, buildDate: '2026-12-03', buildVersion: 1, patchVersion: 1 };
  assert.equal(api.stampMatches(stamp, manifest, 'cities', {}), true);
  preset.selections.names = 'all';
  assert.equal(api.stampMatches(stamp, manifest, 'cities', {}), false);
  assert.equal(api.stampMatches(stamp, manifest, 'cities', { names: 'en' }), true);
  assert.equal(api.stampMatches(stamp, manifest, 'cities', { region: 'atlantis' }), false);
  assert.equal(api.stampMatches(stamp, null, 'cities', { names: 'en' }), true);
  assert.equal(api.stampMatches(stamp, null, 'cities', { names: 'all' }), false);
  assert.equal(api.stampMatches(stamp, null, 'standard', {}), false);
});

test('the mirror search budget can be passed directly to the update planner', () => {
  const manifest = JSON.parse(readFileSync(join(here, '../../builder/configurations.template.json')));
  const selection = api.resolveSelection(manifest, 'cities', { region: 'europe' }, 'immich');
  manifest.search_budgets = {
    'europe/admin-minimal/simplified/landmarks/en': { search_bytes: 20, search_scratch: 35 },
    'planet/no-addresses/simplified/major/all': { search_bytes: 'unknown', search_scratch: 45 },
  };
  assert.deepEqual(api.searchBudget(manifest, selection), { searchBytes: 20, searchScratch: 35 });
  const streets = api.resolveSelection(manifest, 'streets', {}, 'immich');
  assert.equal(api.searchBudget(manifest, streets), null);
  manifest.search_budgets['planet/no-addresses/simplified/major/all'].search_bytes = 2 ** 54;
  assert.deepEqual(api.resolveSelection(manifest, 'cities', { region: 'europe' }, 'immich'), selection);
  assert.equal(api.searchBudget(manifest, streets), null);
  assert.deepEqual(api.searchBudget(manifest, selection), { searchBytes: 20, searchScratch: 35 });
  delete manifest.search_budgets;
  assert.equal(api.searchBudget(manifest, selection), null);

  const date = '2026-12-03';
  const wanted = { region: 'test', mode: 'admin', quality: 'exact', poi_tier: 'none', water: 'none', names: 'en' };
  const path = 'test/admin/place_nodes.bin';
  const planned = {
    build: { date, version: 3, patch_version: 4 },
    files: { [path]: { sha256: 'a'.repeat(64), size_raw: 0, size_zst: 0 } },
    components: { 'mode.admin': { files: [path] }, 'quality.exact': {}, 'poi_tier.none': {}, 'water.none': {}, 'names.en': {} },
    search_budgets: { 'test/admin/exact/none/en': { search_bytes: 20, search_scratch: 35 } },
  };
  const latest = { latest: date, oldest_patches: date, build_version: 3, patch_version: 4 };
  const plan = api.planUpdate({
    latest, builds: { [date]: { manifest: planned } }, local: null, wanted, ...api.searchBudget(planned, wanted),
  });
  assert.equal(plan.kind, 'fresh');
  assert.equal(plan.disk.staging, 20);
  assert.equal(plan.disk.searchScratch, 35);
});
