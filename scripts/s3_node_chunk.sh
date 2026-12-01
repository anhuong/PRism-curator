#!/bin/bash
#SBATCH --job-name=prism-s3c
#SBATCH --partition=cpu
#SBATCH --nodes=1
#SBATCH --ntasks=1
#SBATCH --cpus-per-task=2
#SBATCH --mem=16G
#SBATCH --time=7-00:00:00
#SBATCH --requeue
#SBATCH --output=/proj/checkpoints/anhuong/PRism-synthesis/_curator_multiyear/logs/s3c-%j.out
#SBATCH --error=/proj/checkpoints/anhuong/PRism-synthesis/_curator_multiyear/logs/s3c-%j.err
# Stage3 CHUNKED: fixes the 1-bucket-per-invocation waste. Stage3 parallelizes PER-BUCKET across workers
# (1 worker = 1 bucket from its internal queue). Passing 1 bucket -> 1 worker busy, 39 idle. So here each
# node claims a CHUNK of ~40 not-done buckets and passes ALL of them to ONE stage3 run with --num-workers 40
# -> 40 buckets processed concurrently per node (fills the pool). Pinpointed to $TARGETS (tier1). Each bucket
# pre-filtered to tier repos (filter_bucket.py) into a per-stream scratch tree, then stage3 on the filtered
# chunk. Resumable: stage3 writes per-bucket _DONE.json; our s3_done/<b> marks each bucket; a failed/preempted
# chunk releases its claim. SID = per-node stream id = SLURM_ARRAY_TASK_ID (was buggy "$1" default 0 -> ALL
# nodes collided on one filtered/clone dir). cpu partition: 7d limit, PreemptMode=REQUEUE (preempted job
# auto-requeues and resumes from s3_done markers), no GPU (stage3 is CPU-only). Per-user cap cpu=5000.
set -uo pipefail
CUR=/proj/checkpoints/anhuong/PRism-synthesis/../PRism-curator
CUR=/proj/checkpoints/anhuong/PRism-curator
PY="$CUR/.venv/bin/python"
R=/proj/checkpoints/anhuong/PRism-synthesis/_curator_multiyear
# SID = unique per-node stream id so each node gets its OWN filtered/clone scratch (no collision).
# Array launch: SLURM_ARRAY_TASK_ID (+ SID_OFFSET so a 2nd ADD=1 array's task ids 0-7 don't overlap the
# first array's 0-7). Non-array: fall back to $1, then job id. (Scratch is also job-id-keyed below, so
# this offset is belt-and-suspenders; the claim-queue already prevents double-cloning regardless.)
SID=$(( ${SID_OFFSET:-0} + ${SLURM_ARRAY_TASK_ID:-${1:-${SLURM_JOB_ID:-0}}} ))
WORKERS="${WORKERS:-3}"
TARGETS="${TARGETS:-$R/repo_targets_tier1.txt}"
STAGE2="$R/stage2_out_full"
# NAMESPACE: output + claim/done markers. Defaults = tier-1 (stage3_out, s3_done, s3c_*). For tier-2 (or
# any parallel run) set these to a SEPARATE namespace so it does NOT collide with tier-1's markers/output.
OUT_ROOT="${OUT_ROOT:-$R/stage3_out}"
BKT_DONE_DIR="${BKT_DONE_DIR:-$R/s3_done}"         # per-bucket done markers (resume)
CLAIM_DIR="${CLAIM_DIR:-$R/s3c_claims}"            # chunk claims
CHUNK_DONE_DIR="${CHUNK_DONE_DIR:-$R/s3c_done}"    # chunk done markers
STOP_FLAG="${STOP_FLAG:-$R/STOP_S3C}"               # stop flag (namespace-specific)
# Scratch/clone dirs keyed by a UNIQUE node-instance id (job id + SID), NOT SID alone, so you can launch
# ADDITIONAL array jobs later to scale up without their task ids colliding with a running job's scratch.
# The claim-queue (s3c_claims/) still coordinates which chunk each node takes, so no repo is cloned twice.
NODE_UID="${SLURM_ARRAY_JOB_ID:-${SLURM_JOB_ID:-$$}}_${SID}"
CLONES="$R/clones/node_${NODE_UID}"
FILTERED="$R/stage3_tier/node_${NODE_UID}"
RAYTMP="/tmp/ray_s3c_${SLURM_JOB_ID}_${SID}"
mkdir -p "$CLONES" "$CLAIM_DIR" "$RAYTMP" "$FILTERED" "$BKT_DONE_DIR" "$CHUNK_DONE_DIR" "$R/logs"
[ -f "$TARGETS" ] || { echo "FATAL: targets $TARGETS missing"; exit 1; }
export RAY_object_store_memory=$((64*1024*1024*1024)) RAY_memory_monitor_refresh_ms=0
export RAY_TMPDIR="$RAYTMP"; export TMPDIR="$RAYTMP"
export CUDA_VISIBLE_DEVICES=""
# INSTRUMENTED: per-repo clone_s/extract_s metrics -> clone-vs-extract bottleneck breakdown for Tier-1
export S3_REPO_METRICS="$R/logs/s3_tier1_repo_metrics.tsv"
# clone mode: pass S3_FULL_CLONE through to the stage3 python child (1=full clone, unset/0=blobless).
export S3_FULL_CLONE="${S3_FULL_CLONE:-}"
# AUTHENTICATION (opt-in): if S3_TOKEN_FILE is set, read the PAT from that file into GITHUB_TOKEN so
# stage3's git_env() wires GIT_ASKPASS -> authenticated clones (higher per-IP abuse ceiling than anon).
# Token is read from the 0600 file into the env ONLY; never echoed, never in argv/URL/logs. We print
# only a boolean, never the value. Anonymous (no token) remains the default if S3_TOKEN_FILE unset.
if [ -n "${S3_TOKEN_FILE:-}" ] && [ -f "${S3_TOKEN_FILE}" ]; then
  GITHUB_TOKEN="$(tr -d '[:space:]' < "${S3_TOKEN_FILE}")"; export GITHUB_TOKEN
  AUTHED=$([ -n "$GITHUB_TOKEN" ] && echo yes || echo no)
else
  AUTHED=no
fi

echo "node=$(hostname) job=$SLURM_JOB_ID chunk-stream=$SID workers=$WORKERS authed=$AUTHED start=$(date)"
# PREEMPTION-SAFE: on SIGTERM (cpu partition REQUEUE) or exit, release the in-flight claim so the
# requeued/another node can re-pick that chunk. Done-chunks are protected by s3c_done/ markers.
ACTIVE_CLAIM=""
release_active_claim() {
  [ -n "$ACTIVE_CLAIM" ] && [ ! -f "$CHUNK_DONE_DIR/$ACTIVE_CLAIM" ] && rmdir "$CLAIM_DIR/$ACTIVE_CLAIM" 2>/dev/null
  echo "trap: released claim '$ACTIVE_CLAIM' $(date)"
}
trap 'release_active_claim; exit 143' TERM
trap 'release_active_claim' EXIT
processed=0; consec_fail=0
# CLAIM-REAPER: cpu-partition preemption (SIGKILL after the 10-min window) can skip the TERM trap,
# leaving an ORPHANED claim dir whose node is dead. Other nodes then skip that chunk forever -> the
# fleet self-blocks and drains (observed overnight). Each node, on every loop, releases claims that
# are (a) not done, (b) older than REAP_AGE, AND (c) show NO output growth in their bucket for
# REAP_IDLE (so a live node mid-giant-clone is NEVER reaped). Safe: releasing a claim loses no
# output (progress = _DONE.json/s3_done markers, separate); a live node re-claims on its next loop.
REAP_AGE="${REAP_AGE:-900}"; REAP_IDLE="${REAP_IDLE:-600}"; last_reap=0
reap_orphans() {
  local nowt; nowt=$(date +%s)
  [ $(( nowt - last_reap )) -lt 300 ] && return   # at most once per 5 min per node
  last_reap=$nowt
  local reaped=0 c cid age b bd newest
  for c in "$CLAIM_DIR"/*; do
    [ -d "$c" ] || continue
    cid=$(basename "$c")
    [ "$cid" = "$ACTIVE_CLAIM" ] && continue            # never reap my own active claim
    [ -f "$CHUNK_DONE_DIR/$cid" ] && continue           # done -> leave (not an orphan)
    age=$(( nowt - $(stat -c %Y "$c" 2>/dev/null || echo "$nowt") ))
    [ "$age" -lt "$REAP_AGE" ] && continue              # too fresh -> a node likely just claimed it
    b=$(grep -E "^$cid " "$R/${S3C_QUEUE:-s3c_chunks.txt}" 2>/dev/null | awk '{print $2}')
    bd="$OUT_ROOT/repo_bucket=$(printf %04d "${b:-0}")"
    newest=$(find "$bd" -name '*.parquet' -printf '%T@\n' 2>/dev/null | sort -rn | head -1 | cut -d. -f1)
    if [ -n "$newest" ] && [ $(( nowt - ${newest%.*} )) -lt "$REAP_IDLE" ]; then
      continue                                          # output still growing -> live node, DO NOT reap
    fi
    rmdir "$c" 2>/dev/null && reaped=$((reaped+1))       # orphan -> release for re-claim
  done
  [ "$reaped" -gt 0 ] && echo "reaper: released $reaped orphaned claim(s) $(date)"
}
while :; do
  [ -f "$STOP_FLAG" ] && { echo "STOP, exiting after $processed chunks"; break; }
  [ "$consec_fail" -ge 3 ] && { echo "3 consec fails — exiting"; break; }
  reap_orphans   # release dead nodes' claims so the fleet can't self-block on preemption churn
  # claim a CHUNK id from the chunk queue (s3c_chunks.txt: "<cid> <comma-bucket-list>")
  cid=""; blist=""
  while read -r id buckets; do
    [ -f "$CHUNK_DONE_DIR/$id" ] && continue
    if mkdir "$CLAIM_DIR/$id" 2>/dev/null; then cid="$id"; blist="$buckets"; break; fi
  done < "$R/${S3C_QUEUE:-s3c_chunks.txt}"
  [ -z "$cid" ] && { echo "queue drained, exiting after $processed chunks"; break; }
  ACTIVE_CLAIM="$cid"   # trap releases this if preempted mid-chunk

  nb=$(echo "$blist" | tr ',' ' ' | wc -w)
  echo "== chunk $cid ($nb buckets) $(date) =="; t0=$(date +%s)
  # pre-filter each bucket in the chunk to tier repos (so stage3 only clones tier repos)
  for b in $(echo "$blist" | tr ',' ' '); do
    [ -f "$BKT_DONE_DIR/$b" ] && continue
    rm -rf "$FILTERED/repo_bucket=$(printf %04d $b)" 2>/dev/null
    "$PY" -I "$R/filter_bucket.py" "$TARGETS" "$STAGE2" "$FILTERED" "$b" >/dev/null 2>&1
  done
  # run stage3 on ALL buckets in the chunk at once -> 40 workers each take a bucket.
  # OPTIONAL PIN WRAPPER (default OFF): GitHub's 140.82.112.0/22 range is unroutable from this cluster
  # (TCP 443 timeout); DNS returns IPs in that blocked range, so clones fail. 140.82.116.x/121.x work.
  # pin_git_env.sh would route github.com+codeload.github.com to a working IP (TLS intact). It's a FRAGILE
  # workaround (unshare mount-ns + bind-mount /etc/hosts; GitHub rotates IPs) — PREFER the admin fix
  # (fix routing to 140.82.112.0/22, or add /etc/hosts cluster-wide). Enable the workaround only with
  # S3_USE_PIN=1 (explicit opt-in); default is NO pin.
  PIN=""; [ "${S3_USE_PIN:-0}" = "1" ] && PIN="$R/pin_git_env.sh"
  $PIN "$PY" "$R/${S3C_STAGE3:-stage3_instrumented.py}" --in-root "$FILTERED" --out-root "$OUT_ROOT" \
      --clone-root "$CLONES" --buckets "$blist" \
      --ray-address local --num-workers "$WORKERS" --cpus-per-worker 1 --log-every-s 120 2>&1 | tail -3
  rc=${PIPESTATUS[0]}; dt=$(( $(date +%s)-t0 ))
  # PER-BUCKET CREDITING: trust the curator's per-bucket marker (out/repo_bucket=NNNN/_DONE.json), which
  # stage3 writes the instant EACH bucket finishes, instead of all-or-nothing on chunk rc. A slow/failed
  # bucket then gates only itself: every finished bucket is credited (s3_done/<b>) regardless of siblings,
  # and on preemption the chunk is re-claimable but stage3 skips the already-done buckets (marker present).
  newly=0; alldone=1
  for b in $(echo "$blist" | tr ',' ' '); do
    if [ -f "$OUT_ROOT/repo_bucket=$(printf %04d $b)/_DONE.json" ]; then
      [ -f "$BKT_DONE_DIR/$b" ] || { touch "$BKT_DONE_DIR/$b"; newly=$((newly+1)); }
    else
      alldone=0
    fi
  done
  if [ "$alldone" -eq 1 ]; then
    touch "$CHUNK_DONE_DIR/$cid"; consec_fail=0
    echo "$cid $rc $dt $nb $(date +%s)" >> "$R/logs/s3c_metrics.tsv"
    rm -rf "$FILTERED"/repo_bucket=* 2>/dev/null
    echo "== chunk $cid COMPLETE (${dt}s, $nb buckets, +$newly credited) =="
  else
    # some buckets didn't finish (slow/failed/preempted). Release the chunk so another node can finish the
    # stragglers; the finished buckets stay credited and stage3's _DONE.json skip means they won't redo.
    rmdir "$CLAIM_DIR/$cid" 2>/dev/null
    [ "$rc" -eq 0 ] && consec_fail=0 || consec_fail=$((consec_fail+1))
    echo "== chunk $cid PARTIAL rc=$rc (+$newly credited, released for straggler buckets) =="
    sleep 5
  fi
  ACTIVE_CLAIM=""   # chunk finished (complete or released); nothing for the trap to clean
  processed=$((processed+1))
done
rm -rf "$RAYTMP" 2>/dev/null
echo "chunk-stream $SID done: $processed chunks $(date)"
