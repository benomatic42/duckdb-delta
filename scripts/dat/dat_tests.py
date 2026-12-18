#!/usr/bin/env python3
"""Fetch the pinned DAT corpus and generate sqllogictest files from it.

    python3 scripts/dat/dat_tests.py fetch    [--dest build/dat]          # download, verify, unpack
    python3 scripts/dat/dat_tests.py generate [--corpus DIR] [--out DIR]  # one .test per spec + manifest.tsv

Then run them with DAT_WORKLOADS_PATH set to the corpus, e.g.
    DAT_WORKLOADS_PATH=$PWD/build/dat/v0.0.8 build/release/test/unittest --test-dir . 'test/sql/dat/generated/*'
"""

from __future__ import annotations

import argparse
import collections
import hashlib
import io
import json
import os
import shutil
import sys
import tarfile
import time
import urllib.request

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import translate  # noqa: E402
import write  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))
PIN = os.path.join(HERE, "corpus.json")
KNOWN = os.path.join(HERE, "known_failures.tsv")
# A fetched corpus with fewer workloads was not unpacked right (v0.0.8 has 936). Only the fetch checks it: a
# corpus given with --corpus or DAT_WORKLOADS_PATH may be any size.
MIN_WORKLOADS = 500
# Raise when fetch() unpacks differently (e.g. which workloads Windows leaves out), so old caches are redone.
EXTRACT_VERSION = 2


def _pin() -> dict:
    with open(PIN) as f:
        return json.load(f)


def default_corpus_dir(dest: str) -> str:
    return os.path.join(dest, _pin()["version"])


def _workload_of(member_name: str) -> str:
    """The workload directory a tar member belongs to (the release's names start with './')."""
    parts = [p for p in member_name.split("/") if p not in ("", ".")]
    return parts[0] if parts else ""


def _download(url: str, attempts: int = 3, timeout: int = 120) -> bytes:
    for attempt in range(1, attempts + 1):
        try:
            with urllib.request.urlopen(url, timeout=timeout) as r:
                return r.read()
        except OSError as e:  # URLError, timeouts and resets are all OSErrors
            if attempt == attempts:
                raise SystemExit(f"could not fetch {url} after {attempts} attempts: {e}")
            print(f"fetch attempt {attempt} failed ({e}); retrying", file=sys.stderr)
            time.sleep(2 * attempt)


def _count_workloads(corpus: str) -> int:
    return sum(os.path.isdir(os.path.join(corpus, d, "specs")) for d in os.listdir(corpus)) if os.path.isdir(corpus) else 0


def fetch(dest: str) -> str:
    pin = _pin()
    out = default_corpus_dir(dest)
    marker = os.path.join(out, ".done")
    # The marker names the archive and how it was unpacked, so a change of either unpacks it again.
    done = f"{pin['sha256']} extract-{EXTRACT_VERSION}"
    if os.path.exists(marker) and open(marker).read().strip() == done:
        if _count_workloads(out) >= MIN_WORKLOADS:
            return out
        print(f"{out} is marked done but holds too few workloads; fetching again", file=sys.stderr)
    url = f"https://github.com/delta-incubator/dat/releases/download/{pin['release']}/{pin['asset']}"
    print(f"fetching {url}", file=sys.stderr)
    data = _download(url)
    got = hashlib.sha256(data).hexdigest()
    if got != pin["sha256"]:
        raise SystemExit(f"checksum mismatch for {url}: expected {pin['sha256']}, got {got}")
    if os.path.exists(out):
        shutil.rmtree(out)
    os.makedirs(out)
    with tarfile.open(fileobj=io.BytesIO(data), mode="r:gz") as t:
        members = t.getmembers()
        if os.name == "nt":
            # A few workloads have file names Windows cannot hold (< > : " | ? *); leave those workloads out,
            # as delta-kernel-rs does.
            bad = {_workload_of(m.name) for m in members if any(c in m.name for c in '<>:"|?*')}
            if bad:
                print(f"skipping {len(bad)} workloads with names Windows cannot hold", file=sys.stderr)
            members = [m for m in members if _workload_of(m.name) not in bad]
        if hasattr(tarfile, "data_filter"):
            t.extractall(out, members=members, filter="data")
        else:
            t.extractall(out, members=members)
    n = _count_workloads(out)
    if n < MIN_WORKLOADS:
        raise SystemExit(f"{url} unpacked to only {n} workloads in {out}; refusing it")
    with open(marker, "w") as f:
        f.write(done)
    return out


def generate(corpus: str, out: str, known_path: str) -> collections.Counter:
    known = translate.load_known_failures(known_path)
    if os.path.exists(out):
        shutil.rmtree(out)
    os.makedirs(out)
    counts: collections.Counter = collections.Counter()
    prefix = os.path.relpath(out).replace(os.sep, "/")
    seen = set()
    with open(os.path.join(out, "manifest.tsv"), "w") as manifest:
        manifest.write("spec\ttype\tdisposition\tnote\n")
        for workload, spec_file in translate.iter_specs(corpus):
            if spec_file == f"{workload}_write.json":
                t = write.translate_write_workload(corpus, workload, known, name_prefix=prefix)
            else:
                t = translate.translate_spec(corpus, workload, spec_file, known, name_prefix=prefix)
            if t.disposition == "unsupported" and t.spec_id in known:
                raise SystemExit(f"known_failures.tsv: {t.spec_id} is not generated ({t.note}); remove its entry")
            seen.add(t.spec_id)
            counts[(t.spec_type, t.disposition)] += 1
            manifest.write(f"{t.spec_id}\t{t.spec_type}\t{t.disposition}\t{t.note}\n")
            if t.text is not None:
                path = os.path.join(out, workload, spec_file[:-5] + ".test")
                os.makedirs(os.path.dirname(path), exist_ok=True)
                with open(path, "w") as f:
                    f.write(t.text)
    if not counts:
        raise SystemExit(f"{corpus} holds no DAT specs")
    stale = sorted(k for k in set(known) - seen
                   # on Windows, fetch leaves out workloads whose file names it cannot hold
                   if os.name != "nt" or os.path.isdir(os.path.join(corpus, k.split("/")[0])))
    if stale:
        raise SystemExit("known_failures.tsv names specs that are not in the corpus:\n  " + "\n  ".join(stale))
    return counts


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    f = sub.add_parser("fetch")
    f.add_argument("--dest", default="build/dat")
    g = sub.add_parser("generate")
    g.add_argument("--corpus", help="corpus root (default: $DAT_WORKLOADS_PATH, else fetch into build/dat)")
    g.add_argument("--out", default="test/sql/dat/generated")
    g.add_argument("--known-failures", default=KNOWN)
    a = ap.parse_args(argv)
    if a.cmd == "fetch":
        print(fetch(a.dest))
        return 0
    corpus = a.corpus or os.environ.get(translate.ENV) or fetch("build/dat")
    counts = generate(corpus, a.out, a.known_failures)
    for (stype, disp), n in sorted(counts.items()):
        print(f"{stype:10s} {disp:15s} {n}")
    print(f"total {sum(counts.values())}; wrote {a.out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
