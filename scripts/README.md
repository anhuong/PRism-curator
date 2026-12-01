# Stage-3 PR Enrichment — Workflow

These scripts run **Stage 3** of the PRism curator pipeline: for a selected set of GitHub repos, clone
each repo and extract, per pull request, the real code change — per-commit patches, the squashed
`base..head` diff, the touched base-file contents, and the repo file tree — writing one enriched row
per PR to bucketed Parquet. The enriched output is the training corpus for pr_thoughts / K2-Horizon
mid-training data.

The live run directory is `PRism-synthesis/_curator_multiyear/`; these `scripts/` are the
version-controlled copies of the core launch + worker code. They use the curator's Python venv
(`PRism-curator/.venv`, has pyarrow + ray).

---

## The launch chain

```
  launch_s3.sh N        (tier-1)          ─┐
  launch_tier2.sh N     (tier-2)           ├─►  sbatch --array=0..N-1  s3_node_chunk.sh
  launch_redrive.sh N   (error recovery)  ─┘        (one array task = one compute node)
                                                           │  per node, loop:
                                                           │  1. claim a bucket from the queue (atomic mkdir)
                                                           │  2. filter_bucket.py → keep only this tier's target repos
                                                           │  3. run the enricher:
                                                           ▼
                        [pin_git_env.sh]  python  stage3_batched_instr.py \
                            --in-root <filtered> --out-root <OUT_ROOT> --buckets <list> \
                            --ray-address local --num-workers <WORKERS> --cpus-per-worker 1
```

- **`s3_node_chunk.sh`** is the per-node Slurm job. It loops: claim an unclaimed bucket, pre-filter it
  to the tier's repo allowlist, run stage3 on it, mark it done. Resumable (per-bucket `_DONE.json`),
  preemption-safe (SIGTERM releases the claim; auto-requeue), with a claim-reaper that releases
  orphaned claims left by hard-killed nodes.
- **`stage3_batched_instr.py`** is the enricher (instrumented fork of `stage3_code_enhanced.py`):
  clones each repo once, extracts all its PRs across `S3_INTRA_WORKERS` threads, writes per-repo
  clone/extract metrics. Blobless clone for small repos, full clone for repos with
  `>= S3_FULL_CLONE_MIN_PRS` PRs (amortizes the clone over many PRs).

---

## Tiers (which repos run)

Selected by `_curator_combined/select_repos.py <t1_pr_budget> <t2_pr_budget>` (run as `4000000 21000000`),
filling a **cumulative human-PR budget** from a quality- + permissive-license-filtered, language-balanced
set of GitHub repos:

| Tier | Repos | ~PRs | Profile |
|---|---|---|---|
| tier-1 | 2,243 | ~4M | deep repos (median ~1,125 PR/repo) |
| tier-2 | 103,929 | ~21M | long tail (median ~25 PR/repo) |
| tierfull | 945,704 | all permissive-eligible | not run |

Gates: `merged_human_pr_count>=5`, `bot_merged_pr_ratio<=0.3`, not fork/archived/private, has a
language; **strict permissive license only** (MIT/Apache-2.0/BSD/Unlicense/CC0…; excludes GPL/AGPL/
LGPL/MPL + NONE/NOASSERTION); head-language PR cap for variety; `PER_REPO_PR_CAP=2000` giant guard.
Repo allowlists: `repo_targets_tier1.txt`, `repo_targets_tier2_delta.txt` (tier-2 minus tier-1, no re-clone).

---

## Running it

```bash
# tier-1 (original launcher)
./launch_s3.sh 100

# tier-2 (authenticated, low-concurrency)
WORKERS=20 S3_TOKEN_FILE=$HOME/.secrets/github_read_pat ./launch_tier2.sh 100

# scale up an existing run (joins the queue, no re-clone):
ADD=1 SID_OFFSET=<past-in-use> ./launch_tier2.sh 50

# stop cleanly:  touch STOP_S3C   (tier-1) / STOP_TIER2 / STOP_REDRIVE
```

### Key env knobs
| var | meaning |
|---|---|
| `WORKERS` | buckets processed concurrently per node (Ray workers). 20–40. |
| `S3_INTRA_WORKERS` | threads per repo for PR extract (overlaps blobless lazy-fetch network waits). 8. |
| `S3_FULL_CLONE` / `S3_FULL_CLONE_MIN_PRS` | full-clone policy; full only for repos with ≥50 PRs. |
| `S3_TOKEN_FILE` | path to a GitHub PAT → authenticated clones (higher per-IP rate ceiling). Token read into env only, never logged/argv. |
| `S3_USE_PIN` | route github.com/codeload to a working IP (egress-block workaround). |
| `S3_COMMIT_SECS` | time-based checkpoint cadence (default 150s) so preemption loses minutes not hours. |
| `OUT_ROOT` / `BKT_DONE_DIR` / `CLAIM_DIR` / `S3C_QUEUE` | namespace — set to isolate tier-2 / re-drive from tier-1. |

### Resource note (important)
The cluster sets `DefMemPerCPU=8G`, so the **memory request drives the cpu count**: `cpus = ceil(mem/8G)`.
To shrink cpu footprint, lower `--mem` (e.g. 16G → 2 cpu); `--cpus-per-task=2` alone is silently
overridden. Work is network-I/O-bound (extract lazy-fetches blobs), so few cpus + many worker threads is
correct. Low-cpu nodes are safe (no OOM observed at 16G) for small/medium repos.

---

## Supporting pieces (in `_curator_multiyear/`)
- `monitor_tiers.sh` — per-tick PRs/buckets/nodes/throughput + **output validation** (with-code% / git_error%) + clone_fail%, with alerts.
- `autobackfill.sh` + `backfill_watchdog.sh` / `backfill_job.sbatch` — hold the fleet near a target node count (tops up tier-2); sbatch version survives disconnects.
- `launch_redrive.sh` + `scan_errored*.py` + `build_redrive_targets.py` — **re-drive**: recover PRs that errored (failed-clone / HTTP-403 under throttling, ~24% of output, NOT dead repos) by re-running the failed repos into a fresh namespace, authenticated, at low concurrency.
- `pin_git_env.sh` — DNS-pin wrapper for the GitHub egress-block workaround.

## Known bottlenecks (see `_curator_multiyear/RUN_STATUS.md` + `RUN_NOTES.md` for detail)
1. **GitHub per-IP clone throttle** — too many concurrent clones through shared NAT IPs → `rc=128` /
   HTTP-403 / connect-timeout. Dominant error (~78%). Lever: fewer concurrent clones per IP (lower
   WORKERS), auth, egress spread. More nodes makes it WORSE, not better.
2. **Giant repos** — one bucket = one serial worker; a 50k-PR repo monopolizes a worker for ~35 min
   (tier-1 "tail"). Unavoidable; intra-threads help extract but can't split the serial clone.
3. **Shared per-account cpu-TRES cap + scheduling priority** — effective fleet ceiling ~350–400 nodes,
   bounded by the account cpu pool and fairshare priority, not node count. Max sustained throughput
   ~2,000–2,500 PRs/min at ~400 nodes with good egress.
