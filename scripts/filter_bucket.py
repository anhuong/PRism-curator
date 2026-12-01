#!/usr/bin/env python3
"""Pre-filter ONE Stage2 bucket to only the target repo_ids, so Stage3 clones ONLY target repos.

Reads the target repo_id allowlist (one id per line, e.g. repo_targets_tier1.txt) and the claimed
bucket's Stage2 parquet (stage2_out/repo_bucket=NNNN/*.parquet). Writes a filtered copy containing only
rows whose repo_id is in the allowlist, into <out_root>/repo_bucket=NNNN/ (a per-stream scratch tree),
preserving the repo_bucket=NNNN partition layout so Stage3's --buckets NNNN finds it unchanged.

Prints: "KEPT <rows> repos=<n_target_repos>"  (0 rows => caller skips the bucket; no clone, no Ray).

Usage: filter_bucket.py <targets_file> <stage2_out_root> <filtered_out_root> <bucket_4digit>
Run with `python -I` (inputs are data paths, not trusted code dirs).
"""
import sys, os
import pyarrow.parquet as pq
import pyarrow.dataset as ds
import pyarrow as pa

def main():
    targets_file, s2_root, out_root, bucket = sys.argv[1:5]
    # Stage1/2 write zero-padded dir names (repo_bucket=0404) but bucket_order.txt uses unpadded ints
    # (404). Normalize to 4-digit padding so the dir is found regardless of how the bucket is passed.
    bucket = f"{int(bucket):04d}"
    bdir = os.path.join(s2_root, f"repo_bucket={bucket}")
    if not os.path.isdir(bdir):
        print(f"KEPT 0 repos=0 (no bucket dir {bdir})"); return
    # load allowlist (ints)
    with open(targets_file) as f:
        targets = {int(x) for x in f.read().split() if x.strip()}
    if not targets:
        print("KEPT 0 repos=0 (empty allowlist)"); return

    d = ds.dataset(bdir, format="parquet")
    odir = os.path.join(out_root, f"repo_bucket={bucket}")
    os.makedirs(odir, exist_ok=True)
    kept = 0
    hit_repos = set()
    writer = None
    opath = os.path.join(odir, "prs_filtered.parquet")
    try:
        for batch in d.to_batches(batch_size=50_000):
            if batch.num_rows == 0:
                continue
            rids = batch.column("repo_id").to_pylist()
            mask = [ (r is not None and int(r) in targets) for r in rids ]
            if not any(mask):
                continue
            idx = [i for i, m in enumerate(mask) if m]
            sub = batch.take(pa.array(idx))
            if writer is None:
                writer = pq.ParquetWriter(opath, sub.schema)
            writer.write_table(pa.Table.from_batches([sub]))
            kept += sub.num_rows
            for i in idx:
                hit_repos.add(int(rids[i]))
    finally:
        if writer is not None:
            writer.close()
    if kept == 0:
        # nothing to do; remove the empty partition dir so Stage3 auto-detect never sees it
        try: os.rmdir(odir)
        except OSError: pass
    print(f"KEPT {kept} repos={len(hit_repos)}")

if __name__ == "__main__":
    main()
