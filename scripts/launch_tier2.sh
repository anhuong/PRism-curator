#!/bin/bash
# TIER-2 launcher — fully ISOLATED from tier-1 (separate output + markers), so it can run alongside or after
# tier-1 without collision. Bakes in: the proven PIN (route around GitHub IP block), conditional full-clone,
# no-blobless-fallback for giants, time-checkpoint, and INTRA-REPO PARALLELISM (S3_INTRA_WORKERS=8 — tested
# ~60x speedup, crushes the giant-repo lumps that dominate tier-2).
#
# Usage:   ./launch_tier2.sh [N_NODES]       (default 100)
#          ADD=1 SID_OFFSET=<past-in-use> ./launch_tier2.sh <N>   # scale up
# Prereq:  s3c_chunks_tier2.txt must exist (built by tier2_prep.sh).
set -euo pipefail
R=/proj/checkpoints/anhuong/PRism-synthesis/_curator_multiyear
N="${1:-100}"
[ -f "$R/s3c_chunks_tier2.txt" ] || { echo "FATAL: s3c_chunks_tier2.txt missing — run tier2_prep.sh first"; exit 1; }

# TIER-2 NAMESPACE (separate from tier-1's stage3_out / s3_done / s3c_claims / s3c_done / STOP_S3C)
export OUT_ROOT="$R/stage3_out_tier2"
export BKT_DONE_DIR="$R/s3_done_tier2"
export CLAIM_DIR="$R/s3c_claims_tier2"
export CHUNK_DONE_DIR="$R/s3c_done_tier2"
export STOP_FLAG="$R/STOP_TIER2"
mkdir -p "$OUT_ROOT" "$BKT_DONE_DIR" "$CLAIM_DIR" "$CHUNK_DONE_DIR" "$R/logs"

# tier-2 work + knobs
export TARGETS="$R/repo_targets_tier2_delta.txt"   # tier-2 repos NOT already in tier-1 (no re-clone)
export S3C_QUEUE="s3c_chunks_tier2.txt"
export S3C_STAGE3="stage3_batched_instr.py"
export WORKERS="${WORKERS:-40}"                    # bucket-level parallelism per node
export S3_INTRA_WORKERS="${S3_INTRA_WORKERS:-8}"   # intra-repo PR parallelism (tested ~60x on giants)
export S3_INTRA_MODE="${S3_INTRA_MODE:-thread}"    # thread works now that ops are local (via pin)
export S3_USE_PIN="${S3_USE_PIN:-1}"               # route around GitHub 140.82.112.0/22 block
export S3_FULL_CLONE="${S3_FULL_CLONE:-1}"
export S3_FULL_CLONE_MIN_PRS="${S3_FULL_CLONE_MIN_PRS:-50}"
export S3_NO_BLOBLESS_FALLBACK="${S3_NO_BLOBLESS_FALLBACK:-1}"
export S3_COMMIT_SECS="${S3_COMMIT_SECS:-150}"

ADD="${ADD:-0}"; SID_OFFSET="${SID_OFFSET:-0}"; export SID_OFFSET
last=$(( N - 1 ))
[ "$ADD" = "1" ] || rm -f "$STOP_FLAG"
echo "TIER-2 launch: N=$N workers=$WORKERS intra=$S3_INTRA_WORKERS pin=$S3_USE_PIN out=$OUT_ROOT"
echo "  queue=$S3C_QUEUE chunks=$(wc -l < "$R/$S3C_QUEUE") targets=$(wc -l < "$TARGETS") buckets_done=$(ls "$BKT_DONE_DIR" 2>/dev/null|wc -l)"
JID=$(sbatch --parsable --array=0-"$last" --export=ALL "$R/s3_node_chunk.sh")
echo "$JID" >> "$R/.tier2_arrayjobs"
echo "launched tier-2 array $JID (0-$last) | stop: touch $STOP_FLAG | scale: ADD=1 SID_OFFSET=$N ./launch_tier2.sh <M>"
