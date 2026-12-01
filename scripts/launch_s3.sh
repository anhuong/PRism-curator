#!/bin/bash
# Canonical Stage-3 tier-1 launcher. Submits an N-node Slurm ARRAY of s3_node_chunk.sh over the chunk
# queue, exporting the exact env the pipeline needs. Each array task = 1 node = 1 chunk-stream (SID =
# SLURM_ARRAY_TASK_ID -> own filtered/clone scratch, no collision). cpu partition, requeue-safe.
#
# Usage:  ./launch_s3.sh [N_NODES]        (default 8 = the measured throughput knee; 94 PR/min at 8x20)
# Env knobs (override inline, e.g.  S3_FULL_CLONE=1 ./launch_s3.sh 8):
#   WORKERS         workers per node                      (default 40)
#   S3C_QUEUE       chunk queue file                      (default s3c_chunks_40.txt)
#   S3C_STAGE3      stage3 script                         (default stage3_batched_instr.py)
#   S3_FULL_CLONE   1 = full clone (local extract, no per-PR network); unset = blobless (default unset)
#   TARGETS         tier target repo list                 (default repo_targets_tier1.txt)
set -euo pipefail
R=/proj/checkpoints/anhuong/PRism-synthesis/_curator_multiyear
N="${1:-8}"
export WORKERS="${WORKERS:-40}"
export S3C_QUEUE="${S3C_QUEUE:-s3c_chunks_40.txt}"
export S3C_STAGE3="${S3C_STAGE3:-stage3_batched_instr.py}"
export S3_FULL_CLONE="${S3_FULL_CLONE:-}"          # empty = blobless policy off; "1" = conditional full clone
export S3_FULL_CLONE_MIN_PRS="${S3_FULL_CLONE_MIN_PRS:-50}"  # full-clone only repos with >= this many PRs
export S3_INTRA_WORKERS="${S3_INTRA_WORKERS:-8}"   # intra-repo PR parallelism (threads per bucket-worker)
export TARGETS="${TARGETS:-$R/repo_targets_tier1.txt}"
# SID_OFFSET: on scale-up (ADD=1), offset this array's SIDs past the running array's node count so task ids
# don't overlap. Caller can override; default = count of nodes already launched (sum of prior waves' N).
export SID_OFFSET="${SID_OFFSET:-0}"
# SCALE-UP: set ADD=1 to launch N MORE nodes that JOIN the running queue (does NOT clear STOP/markers; each
# node uses a unique scratch dir keyed by its own job id, and the claim-queue prevents double-cloning).
ADD="${ADD:-0}"
mkdir -p "$R/s3c_claims" "$R/s3c_done" "$R/s3_done" "$R/logs"
last=$(( N - 1 ))
if [ "$ADD" = "1" ]; then
  echo "SCALE-UP: adding $N nodes to the running queue (STOP flag + done-markers untouched)"
else
  rm -f "$R/STOP_S3C"
  echo "launch: N=$N nodes workers=$WORKERS stage3=$S3C_STAGE3 full_clone='${S3_FULL_CLONE:-off}' queue=$S3C_QUEUE"
fi
echo "  chunks=$(wc -l < "$R/$S3C_QUEUE") buckets_done=$(ls "$R/s3_done" 2>/dev/null|wc -l)/899 _DONE.json=$(find "$R/stage3_out" -name _DONE.json 2>/dev/null|wc -l)"
# --export=ALL ensures WORKERS/S3C_*/S3_FULL_CLONE/TARGETS reach the sbatch job + its child python.
JID=$(sbatch --parsable --array=0-"$last" --export=ALL "$R/s3_node_chunk.sh")
# track all array jobs (append on scale-up so STOP/monitor cover every wave)
echo "$JID" >> "$R/.s3_tier1_arrayjobs"
echo "$JID" > "$R/.s3_tier1_arrayjob"
echo "launched array $JID (0-$last) | add more: ADD=1 $0 <N> | stop cleanly: touch $R/STOP_S3C"
