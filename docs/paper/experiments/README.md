# Paper experiments

Harnesses behind the tables in sections 8 and 9 of the paper. They drive the public analyzer and sniffer APIs and are not part of the workspace.

```sh
cd docs/paper/experiments
CARGO_TARGET_DIR=../../../target cargo run --release --bin decisions
python3 good_turing.py
```

`sniff_heldout` reads `label<TAB>path` lines on stdin. The held-out run in the paper sampled up to 150 files per extension from the build machine's file system:

```sh
pick(){ find / -xdev -type f -name "*.$1" -size +200c -size -4M -not -path '/proc/*' -not -path '/home/*' 2>/dev/null | shuf -n 150 | sed "s/^/$2\t/"; }
{ pick json json; pick xml xml; pick svg xml; pick csv csv; pick tsv tsv; pick yaml yaml; pick yml yaml; pick ini ini; } \
  | CARGO_TARGET_DIR=../../../target cargo run --release --bin sniff_heldout
```

Results depend on the machine's files; the paper's numbers came from a Linux build container with a cloud SDK and several language toolchains installed.
