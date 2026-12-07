use super::*;
use fst::automaton::Str;

fn sources() -> Vec<(Vec<u8>, u64)> {
    let words = ["anchor", "anchors", "banal", "banana", "bananas", "band", "bandit", "far", "ålesund"];
    let mut keys = words.into_iter().map(|s| s.as_bytes().to_vec()).collect::<Vec<_>>();
    keys.extend((0..BLOCK_ROWS * 2 + 3).map(|i| format!("banana {i:03}").into_bytes()));
    keys.sort();
    keys.into_iter().enumerate().map(|(i, k)| (k, (i * 271) as u64)).collect()
}

#[test]
fn routed_walks_match_the_fst_across_blocks_and_singletons() {
    let entries = sources();
    let tmp = crate::fixture::TempDir::new("routed-keys");
    let mut input = fst::MapBuilder::memory();
    for (key, value) in &entries {
        input.insert(key, *value).unwrap();
    }
    let original = Keys::new(input.into_inner().unwrap()).unwrap();
    let dict = zstd_safe::CDict::create(b"banana anchor bandit", LEVEL);
    let prepared = Arc::new(zstd_safe::DDict::create(b"banana anchor bandit"));
    for (storage, min_route) in [(Storage::Zstd, MIN_ROUTE_BYTES), (Storage::Raw, MIN_ROUTE_BYTES), (Storage::Zstd, 7)] {
        let route_file = tmp.0.join("routes");
        let block_file = tmp.0.join("blocks");
        let mut writer = fst::MapBuilder::new(File::create(&route_file).unwrap()).unwrap();
        let mut blocks = BufWriter::new(File::create(&block_file).unwrap());
        let mut pack = Pack::new(storage, &dict);
        for (route, group) in Groups::new(original.stream(), min_route) {
            pack.write(&mut writer, &mut blocks, &route, &group).unwrap();
        }
        writer.finish().unwrap();
        blocks.flush().unwrap();

        let routes = Keys::new(std::fs::read(&route_file).unwrap()).unwrap();
        let blocks = Blocks::open(&block_file, storage, Some(prepared.clone())).unwrap();
        assert_eq!(routes.get(b"far"), original.get(b"far").map(|v| v << 1));
        let collect = |prefix: &str| {
            let mut got = Vec::new();
            blocks.visit(&routes, Str::new(prefix).starts_with(), prefix.as_bytes(), |k, v, _| {
                got.push((k.to_vec(), v));
                true
            });
            got
        };
        for prefix in ["", "b", "ban", "banana", "banana 032", "banana 063", "band", "cat", "å"] {
            assert_eq!(collect(prefix), entries.iter().filter(|(key, _)| key.starts_with(prefix.as_bytes())).cloned().collect::<Vec<_>>());
        }
        for (key, value) in &entries {
            let key = std::str::from_utf8(key).unwrap();
            assert_eq!(blocks.get(&routes, key), Some(*value), "{key}");
        }
        assert_eq!(blocks.get(&routes, "ban"), None);

        let lev = levenshtein_automata::LevenshteinAutomatonBuilder::new(1, true);
        for prefix in [false, true] {
            let dfa = if prefix { lev.build_prefix_dfa("banan") } else { lev.build_dfa("banan") };
            let mut expected = Vec::new();
            let aut = crate::query::Anchored { first: b"b", dfa: &dfa };
            let mut base = original.search_with_state(&aut);
            while let Some((k, v, state)) = base.next() {
                expected.push((k.to_vec(), v, dfa.distance(state.1)));
            }
            let mut got = Vec::new();
            blocks.visit(&routes, &aut, b"b", |k, v, state| {
                got.push((k.to_vec(), v, dfa.distance(state.1)));
                true
            });
            assert_eq!(got, expected);
        }
        let mut stops = 0;
        blocks.visit(&routes, Str::new("banana").starts_with(), b"banana", |_, _, _| {
            stops += 1;
            false
        });
        assert_eq!(stops, 1);
    }
}

#[test]
fn truncated_and_impossible_front_codes_stop_the_block() {
    let mut key = Vec::new();
    for data in [&[0][..], &[1, 0, 0], &[0, 2, b'a'], &[0, 1, b'a']] {
        key.clear();
        assert!(read_entry(data, &mut 0, &mut key, 0).is_none());
    }
}
