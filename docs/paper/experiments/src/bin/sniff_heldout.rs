use std::collections::BTreeMap;
use std::io::BufRead;
fn main() {
    // stdin: "<label>\t<path>"
    let mut tally: BTreeMap<String, BTreeMap<String, u32>> = BTreeMap::new();
    for line in std::io::stdin().lock().lines() {
        let line = line.unwrap();
        let (label, path) = line.split_once('\t').unwrap();
        let Ok(bytes) = std::fs::read(path) else { continue };
        let rep = shapez_sniff::sniff(&bytes);
        let got = rep.best().map(|c| format!("{:?}", c.syntax)).unwrap_or("Unknown".into());
        *tally.entry(label.into()).or_default().entry(got).or_default() += 1;
    }
    for (l, m) in tally { let tot: u32 = m.values().sum(); println!("{l} (n={tot}): {:?}", m); }
}
