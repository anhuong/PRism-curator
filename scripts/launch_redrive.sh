#!/bin/bash
# RE-DRIVE: recover the ~1.3M PRs that errored (mostly 403/egress under fleet load) by re-processing
# the errored buckets AUTHENTICATED at LOW concurrency (fewer workers/node) so we don't re-trip the
# per-IP clone abuse limit. ISOLATED namespace so it never collides with the live tier-1/tier-2 fleet.
#
# Strategy: the errored PRs live inside already-partially-done buckets. stage3 resumes per bucket
# (row-level skip of already-enriched PRs via committed_rows), so re-running a bucket AUTHENTICATED
# retries ONLY the still-missing (errored) PRs and appends their now-successful extracts. We point the
# re-drive at a SEPARATE output root so we can validate the recovered rows before merging.
#
# Usage:  ./launch_redrive.sh [N_NODES]      (default 100)
#         ADD=1 SID_OFFSET=<n> ./launch_redrive.sh <M>   # scale up
set -euo pipefail
R=/proj/checkpoints/anhuong/PRism-synthesis/_curator_multiyear
CUR_PY=/proj/checkpoints/anhuong/PRism-curator/.venv/bin/python
N="${1:-100}"
# queue now built from TARGETS (failed repos), so redrive_buckets.tsv is no longer required.
[ -f "$R/repo_targets_redrive.txt" ] || { echo "FATAL: repo_targets_redrive.txt missing"; exit 1; }
# RESOURCE FOOTPRINT: work is network-I/O-bound (87% extract, lazy-fetch waiting), NOT cpu-bound, and
# we run WORKERS(12-20) processes on few cpus. So fewer cpus/node is fine + frees cluster for others.
# NOTE: cluster has DefMemPerCPU=8G, so mem REQUEST drives cpu count: cpus = ceil(mem/8G).
# To actually get 2 cpus we must set mem<=16G (not just --cpus-per-task=2, which gets overridden).
# 16G is a TEST floor — watch for OOM on giant full-clone extracts; raise if OOM_KILLED appears.
REDRIVE_CPUS="${REDRIVE_CPUS:-2}"
REDRIVE_MEM="${REDRIVE_MEM:-16G}"   # 16G/8 = 2 cpus (the actual lever is mem, not cpus-per-task)

# RE-DRIVE NAMESPACE (fully separate from tier-1 and tier-2)
export OUT_ROOT="$R/stage3_redrive_out"
export BKT_DONE_DIR="$R/s3_done_redrive"
export CLAIM_DIR="$R/s3c_claims_redrive"
export CHUNK_DONE_DIR="$R/s3c_done_redrive"
export STOP_FLAG="$R/STOP_REDRIVE"
mkdir -p "$OUT_ROOT" "$BKT_DONE_DIR" "$CLAIM_DIR" "$CHUNK_DONE_DIR" "$R/logs"

# AUTH + LOW CONCURRENCY (the two levers that fix 403s)
export S3_TOKEN_FILE="${S3_TOKEN_FILE:-$HOME/.secrets/github_read_pat}"   # launcher loads -> GITHUB_TOKEN
export WORKERS="${WORKERS:-12}"                 # LOW: ~12 buckets/node (vs 40) -> far fewer concurrent clones/IP
export S3_INTRA_WORKERS="${S3_INTRA_WORKERS:-8}"
export S3_INTRA_MODE="${S3_INTRA_MODE:-thread}"
export S3_USE_PIN="${S3_USE_PIN:-1}"
export S3_FULL_CLONE="${S3_FULL_CLONE:-1}"
export S3_FULL_CLONE_MIN_PRS="${S3_FULL_CLONE_MIN_PRS:-50}"
export S3_NO_BLOBLESS_FALLBACK="${S3_NO_BLOBLESS_FALLBACK:-1}"
export S3_COMMIT_SECS="${S3_COMMIT_SECS:-150}"
export S3_REPO_METRICS="$R/logs/s3_redrive_repo_metrics.tsv"   # SEPARATE metrics so clone_fail% is re-drive-only

# Re-drive QUEUE = the buckets that ACTUALLY contain the failed repos ({repo_id%1024 for failed}).
# NOTE: do NOT rebuild from redrive_buckets.tsv (git_error STATS buckets) — those don't align with the
# failed-repo TARGETS and 70% had zero failed repos -> nodes spun on empty input. Build from TARGETS.
Q="$R/s3c_chunks_redrive.txt"
"$CUR_PY" -I -c "
import sys
failed=set(int(x) for x in open('$R/repo_targets_redrive.txt').read().split() if x.strip())
buckets=sorted(set(r%1024 for r in failed))
open('$Q','w').write('\n'.join(f'{i} {b}' for i,b in enumerate(buckets,1))+'\n')
print(f'built queue: {len(buckets)} buckets holding {len(failed)} failed repos',file=sys.stderr)
" 2>&1 || { echo "FATAL: could not build re-drive queue"; exit 1; }
export S3C_QUEUE="s3c_chunks_redrive.txt"
export S3C_STAGE3="stage3_batched_instr.py"
# The errored buckets span tier-1 + tier-2, so TARGETS must be the COMBINED allowlist (union of both
# tiers' repos) so filter_bucket keeps the right repos in each re-driven bucket. Build it if missing.
if [ ! -f "$R/repo_targets_redrive.txt" ]; then
  cat "$R/repo_targets_tier1.txt" "$R/repo_targets_tier2_delta.txt" 2>/dev/null | sort -un > "$R/repo_targets_redrive.txt"
fi
export TARGETS="$R/repo_targets_redrive.txt"

ADD="${ADD:-0}"; SID_OFFSET="${SID_OFFSET:-0}"; export SID_OFFSET
last=$(( N - 1 ))
[ "$ADD" = "1" ] || rm -f "$STOP_FLAG"
# RUN ON gpu-mid: the cpu lane is blocked (MaxCpuPerAccount). gpu-mid has capacity for CPU work IF we
# request 1 GPU (scheduler requires it to be eligible there). We do NOT use the GPU (CUDA_VISIBLE_DEVICES=""
# in the node script). Higher preemption risk is fine: stage3 resumes per-bucket. CLI flags override the
# #SBATCH --partition=cpu directive. PART/GRES overridable; default gpu-mid + 1 gpu.
PART="${REDRIVE_PARTITION:-gpu-mid}"
GRES="${REDRIVE_GRES:-gpu:1}"
echo "RE-DRIVE launch: N=$N workers=$WORKERS authed=yes pin=$S3_USE_PIN part=$PART gres=$GRES out=$OUT_ROOT"
echo "  queue=$S3C_QUEUE chunks=$(wc -l < "$Q") errored_repos=$(wc -l < "$TARGETS")"
JID=$(sbatch --parsable --array=0-"$last" --partition="$PART" --gres="$GRES" \
      --cpus-per-task="$REDRIVE_CPUS" --mem="$REDRIVE_MEM" --export=ALL "$R/s3_node_chunk.sh")
echo "$JID" >> "$R/.redrive_arrayjobs"
echo "launched re-drive array $JID (0-$last) on $PART | stop: touch $STOP_FLAG"
