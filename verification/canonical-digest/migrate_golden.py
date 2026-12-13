#!/usr/bin/env python3
# -- LICENSE HEADER -------------------------------------------
# SPDX-FileCopyrightText: 2026 GoodLabs Studio
# SPDX-License-Identifier: Apache-2.0
# -- END LICENSE HEADER ---------------------------------------

"""One-off migration of the golden definition-digest baseline to the canonical encoding (#525, S22).

Inputs: the golden file, old.tsv (key TAB digest, produced by the encoder of the base commit over the registered definitions, the derived
definitions and single-field perturbations of each) and new.tsv (the same keys from the canonical encoder).

  (a) the set of registered definitions (kind, id, revision) in the golden file equals the set in new.tsv, and every old digest of a
      registered definition equals the digest the golden file records (so old.tsv is the encoder the baseline was produced by);
  (b) each registered digest is recomputed from the canonical encoding (new.tsv);
  (c) the golden file is rewritten, keeping every comment and the order of every line;
  (d) the partition of all keys by old digest equals the partition by new digest: two definitions that were equal still are and two that
      differed still differ (an unreadable definition, ERROR, is its own class in both).
"""
import sys

golden_path, old_path, new_path = sys.argv[1:4]
write = len(sys.argv) > 4 and sys.argv[4] == "--write"


def read_tsv(path):
    out = {}
    for line in open(path, encoding="utf-8"):
        line = line.rstrip("\n")
        if not line:
            continue
        key, digest = line.rsplit("\t", 1)
        if key in out:
            raise SystemExit("repeated key " + key)
        out[key] = digest
    return out


old, new = read_tsv(old_path), read_tsv(new_path)
if old.keys() != new.keys():
    raise SystemExit("old and new do not cover the same definitions: %d only old, %d only new"
                     % (len(old.keys() - new.keys()), len(new.keys() - old.keys())))

lines = open(golden_path, encoding="utf-8", newline="").read().split("\n")
golden = {}
for line in lines:
    if not line.strip() or line.startswith("#"):
        continue
    key, digest = line.rsplit(" ", 1)
    golden[key] = digest

registered = {k for k in new if " #" not in k and k.split(" ", 1)[0] in ("catalogue", "hand-built")}
# (a)
if set(golden) != registered:
    raise SystemExit("the registered definitions differ: golden-only %s, registered-only %s"
                     % (sorted(set(golden) - registered)[:5], sorted(registered - set(golden))[:5]))
bad = [k for k in golden if old[k] != golden[k]]
if bad:
    raise SystemExit("the old encoder does not reproduce the baseline for %d lines, e.g. %s" % (len(bad), bad[:3]))
print("(a) %d registered definitions; the old encoder reproduces every baseline digest" % len(golden))

# (d)
def partition(digests):
    groups = {}
    for key, digest in digests.items():
        groups.setdefault(digest, set()).add(key)
    return {frozenset(g) for g in groups.values()}

p_old, p_new = partition(old), partition(new)
if p_old != p_new:
    only_old = p_old - p_new
    only_new = p_new - p_old
    print("partitions differ: %d classes only before, %d only after" % (len(only_old), len(only_new)))
    for g in list(only_old)[:5]:
        print("  before:", sorted(g)[:4])
    for g in list(only_new)[:5]:
        print("  after:", sorted(g)[:4])
    raise SystemExit(1)
errors = [k for k, v in new.items() if v == "ERROR"]
print("(d) %d definitions (%d registered, %d derived or perturbed), %d equality classes before and after, identical; %d unreadable"
      % (len(new), len(registered), len(new) - len(registered), len(p_new), len(errors)))
if any(old[k] == "ERROR" for k in registered) or any(new[k] == "ERROR" for k in registered):
    raise SystemExit("a registered definition has no digest")
unchanged = sorted(k for k in golden if golden[k] == new[k])
print("(b) %d of %d registered digests change; unchanged (they hash no message text): %s" % (len(golden) - len(unchanged), len(golden), unchanged))

if write:
    out = []
    for line in lines:
        if line.strip() and not line.startswith("#"):
            key, _ = line.rsplit(" ", 1)
            line = key + " " + new[key]
        out.append(line)
    open(golden_path, "w", encoding="utf-8", newline="").write("\n".join(out))
    print("(c) wrote " + golden_path)
