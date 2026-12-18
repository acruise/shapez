use rand::{rngs::StdRng, Rng, SeedableRng, seq::SliceRandom};
use serde_json::{json, Map, Value};
use shapez::analyzer::StreamingAnalyzer;
use shapez_json::drive_document;
use std::time::Instant;

fn run(docs: &[Value]) -> (String, f64) {
    let mut a = StreamingAnalyzer::new();
    let t = Instant::now();
    for (i, d) in docs.iter().enumerate() { drive_document(&mut a, i as u64, d); }
    let secs = t.elapsed().as_secs_f64();
    (a.report(), docs.len() as f64 / secs)
}
fn decisions(r: &str) -> String {
    r.lines().filter(|l| l.contains("decision:") || l.contains("element cluster"))
        .take(4).map(|l| l.trim().to_string()).collect::<Vec<_>>().join(" | ")
}
fn uuid(r: &mut StdRng) -> String { format!("{:08x}-{:04x}-4{:03x}-a{:03x}-{:012x}", r.gen::<u32>(), r.gen::<u16>(), r.gen::<u16>()&0xfff, r.gen::<u16>()&0xfff, r.gen::<u64>()&0xffffffffffff) }

fn main() {
    let mut r = StdRng::seed_from_u64(7);
    let n = 1000;
    // E1: wide stable record of width W
    for w in [16usize, 63, 64, 65, 200] {
        let docs: Vec<Value> = (0..n).map(|_| { let mut m = Map::new(); for k in 0..w { m.insert(format!("metric_{k:03}"), json!(r.gen::<i32>())); } Value::Object(m) }).collect();
        println!("E1 wide record W={w}: {}", decisions(&run(&docs).0));
    }
    // E2: sparse record: pool P keys, each doc carries D of them
    for (p, d) in [(20usize, 4usize), (40, 8), (60, 10), (100, 5)] {
        let pool: Vec<String> = (0..p).map(|k| format!("opt_{k:03}")).collect();
        let docs: Vec<Value> = (0..n).map(|_| { let mut m = Map::new(); for k in pool.choose_multiple(&mut r, d) { m.insert(k.clone(), json!(r.gen::<bool>())); } Value::Object(m) }).collect();
        println!("E2 sparse record pool={p} per-doc={d}: {}", decisions(&run(&docs).0));
    }
    // E3: true map with UUID keys, few per doc, at small n
    for nn in [3usize, 5, 10, 50] {
        let docs: Vec<Value> = (0..nn).map(|_| { let mut m = Map::new(); for _ in 0..2 { m.insert(uuid(&mut r), json!({"enabled": r.gen::<bool>()})); } Value::Object(m) }).collect();
        println!("E3 uuid map n={nn} 2 keys/doc: {}", decisions(&run(&docs).0));
    }
    // E3b: enumeration-keyed map: keys from small fixed vocabulary (country codes), dense values
    { let vocab: Vec<String> = (0..12).map(|i| format!("C{i:02}")).collect();
      let docs: Vec<Value> = (0..n).map(|_| { let mut m = Map::new(); for k in vocab.choose_multiple(&mut r, 3) { m.insert(k.clone(), json!(r.gen_range(0..100))); } Value::Object(m) }).collect();
      println!("E3b country-keyed counts (12 vocab, 3/doc): {}", decisions(&run(&docs).0)); }
    // E4: fixed-length bag of iid tags
    for len in [3usize, 5, 16, 17] {
        let docs: Vec<Value> = (0..n).map(|_| json!({"tags": (0..len).map(|_| r.gen_range(0..50)).collect::<Vec<i64>>()})).collect();
        println!("E4 fixed-len iid bag len={len}: {}", decisions(&run(&docs).0));
    }
    // E4b: variable length tuple-ish: [lat, lon] or [lat, lon, alt]
    { let docs: Vec<Value> = (0..n).map(|_| if r.gen_bool(0.8) { json!({"pt":[r.gen::<f64>(), r.gen::<f64>()]}) } else { json!({"pt":[r.gen::<f64>(), r.gen::<f64>(), r.gen::<f64>()]}) }).collect();
      println!("E4b point 2D 80%/3D 20%: {}", decisions(&run(&docs).0)); }
    // E5: array of maps (elements are UUID-keyed objects)
    { let docs: Vec<Value> = (0..n).map(|_| { let els: Vec<Value> = (0..5).map(|_| { let mut m = Map::new(); for _ in 0..2 { m.insert(uuid(&mut r), json!(r.gen::<bool>())); } Value::Object(m) }).collect(); json!({"items": els}) }).collect();
      let (rep, _) = run(&docs);
      println!("E5 array of uuid-keyed maps: {}", decisions(&rep)); }
    // E6: record-then-map drift: first half record {a,b}, second half uuid-keyed
    { let mut docs: Vec<Value> = (0..n/2).map(|_| json!({"o": {"a": 1, "b": 2}})).collect();
      for _ in 0..n/2 { let mut m = Map::new(); m.insert(uuid(&mut r), json!(1)); docs.push(json!({"o": Value::Object(m)})); }
      println!("E6 record then map: {}", decisions(&run(&docs).0)); }
    // T: throughput over samples
    for name in ["record_stable", "templated_skew", "nested_wildcards", "polymorphic_array_discriminated", "random_tree"] {
        let p = format!("{}/../../../samples/{name}.jsonl", env!("CARGO_MANIFEST_DIR"));
        let txt = std::fs::read_to_string(&p).unwrap();
        let docs: Vec<Value> = txt.lines().map(|l| serde_json::from_str(l).unwrap()).collect();
        let mut best = 0f64; for _ in 0..5 { best = best.max(run(&docs).1); }
        let bytes = txt.len() as f64 / docs.len() as f64;
        println!("T {name}: {} docs, {:.0} B/doc, {:.0} docs/s, {:.1} MB/s", docs.len(), bytes, best, best*bytes/1e6);
    }
}
