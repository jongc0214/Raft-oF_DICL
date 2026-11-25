#!/usr/bin/env bash
#
# client_scaling_sweep.sh -- 동시 클라이언트 수를 1 부터 2배씩 64 까지 늘리며
#                            3-node Raft 의 apply 지연(breakdown 없음)을 잰다
#
# 묻는 것: **클라이언트가 늘어 리더에 요청이 겹칠 때 명령 하나의 지연이 어떻게
# 늘어나고, 처리량은 어디서 꺾이는가.**
# size_latency_sweep.sh 와 같은 -op apply (apply-timed 아님) 를 쓰고, 클라이언트
# 수만 바꾼다. 클라이언트 C 개는 run_raftof_par.sh 와 같은 시작 장벽
# (-start-file) 으로 동시에 출발한다. 각 클라이언트는 batch 1 로 응답을 받아야
# 다음 명령을 보내므로(closed loop) 동시에 떠 있는 명령은 최대 C 개다.
#
# **지점 값은 서버 쪽 시계다** (size_latency_sweep.sh 머리 주석과 같다).
# 리더가 server->apply() 한 번을 재서 latency_nanos 로 돌려준 값이다.
#   들어가는 것: 리더가 요청을 받은 뒤 persist·복제·커밋·apply 까지. 리더 안에서
#                다른 클라이언트 요청 뒤에 줄 선 시간도 들어간다
#   빠지는 것  : 클라이언트↔리더 네트워크, proto 처리, busy 재시도 대기
# 클라이언트 벽시계 us/command(= 그 클라이언트의 wall / N)는 client_* 컬럼에 남긴다.
#
# **서버는 이미 떠 있다고 가정한다.** 노드를 띄우지도 죽이지도 않는다.
#
# 사용법:
#   ./scripts/client_scaling_sweep.sh rdma|tcp|tcp-ib [출력디렉터리]
#
#   rdma|tcp|tcp-ib  구성 이름. **노드를 띄운 start_node.sh 3번째 인자와 같아야 한다**
#
# 환경변수:
#   CLIENTS      동시 클라이언트 수 목록 (기본 1 2 4 8 16 32 64)
#   SIZES        **엔트리** 바이트 목록, 32B 헤더 포함 (기본 4096). 크기마다 CLIENTS 전부를 돈다
#   N            **클라이언트 하나당** 명령 수 (기본 10000). 지점 전체 명령 = C × N
#   REPS         지점당 반복 횟수 (기본 3)
#   ADDRS TIMEOUT_S BIN RING_BYTES WARMUP WARMUP_SIZE WARMUP_BATCH WARMUP_N BUSY_WARN
#                size_latency_sweep.sh 와 같은 뜻
#   READY_TIMEOUT_S  클라이언트 C 개가 모두 연결·리더 확인을 마칠 때까지 기다리는 시간 (기본 120)
#
# 출력 (출력디렉터리 안):
#   clients.csv  클라이언트 하나당 한 행
#                transport,size_bytes,clients,rep,client_id,rc,srv_samples,srv_avg_us,
#                wall_ms,client_us_per_cmd,busy_retries
#   raw.csv      (size, clients, rep) 당 한 행
#                transport,size_bytes,clients,rep,ok_clients,samples,srv_avg_us,
#                client_us_per_cmd,elapsed_s,kops,ae_per_entry_batch,busy_retries
#   summary.csv  (size, clients) 당 한 행 = raw.csv 의 반복 평균 (busy 는 합)
#   s<size>-c<C>-r<rep>/  클라이언트 로그 c<i>.log, ae_before/after.txt
#
# ── 읽기 전에 알 것 ───────────────────────────────────────────────────────
#
# (1) **지연은 평균(srv_avg)만 낸다** (클라이언트별 avg 를 표본 수로 가중).
#     클라이언트는 자기 p50/p99 요약만 찍으므로 전체 백분위는 만들 수 없어 뺐다.
#
# (2) **busy 응답은 표본을 남기지 않는다.** 클라이언트가 많아 링이 차서 busy 가
#     나면 그 대기는 srv_* 에서 빠지고 client_us_per_cmd 와 kops 에만 들어간다.
#     busy_retries 가 BUSY_WARN 을 넘으면 경고한다. 그 지점의 srv_* 는 낮게 나온다.
#
# (3) kops = 지점 전체 명령 수(C × N) / 클라이언트 wall_ms 의 최댓값.
#     wall 은 각 클라이언트가 장벽 해제 직후부터 마지막 응답까지 잰 값이다 (시작 차이 ~1ms).
#     elapsed_s(스크립트가 잰 장벽 해제 ~ 모든 프로세스 종료)는 쓰지 않는다 -- 마지막
#     응답 뒤 프로세스 종료(RDMA disconnect / QP·MR 해제)가 0.1~1.2s 씩 들쭉날쭉하게
#     들어가 kops 를 깎았다 (2026-11-19, c=8 에서 wall 1.73s vs elapsed 2.80s).
#     elapsed_s 는 그 차이를 보려고 raw.csv 에 남긴다.
#
# (4) ae_per_entry_batch = 리더 AE 한 번에 실린 엔트리 수 (ae-stats 전후 차이, 리더만).
#     클라이언트가 늘면 그룹 커밋으로 커진다 -- 지연이 덜 늘어나는 이유를 여기서 본다.
#
# (5) **CPU.** rdma 클라이언트는 2026-11-19 부터 스핀하지 않고 완료 이벤트로 깨어난다
#     (raft_client 가 rdma_set_client_spin_us(0)). 그 전 빌드는 RPC 마다 최대 2ms
#     스핀해 클라이언트 하나가 코어 하나를 잡았고, C > nproc 에서 처리량이 무너졌다
#     -- 두 빌드의 결과를 섞지 말 것. tcp 클라이언트는 여전히 스핀한다.
#     리더는 연결마다 스레드 하나가 계속 스핀한다(kSpinServeUs = -1) -- C=64 면 리더
#     호스트에 스핀 서버 스레드 64 개다. C 가 이 호스트 nproc 를 넘으면 경고한다. 클라이언트를 Raft 노드와 같은
#     호스트에서 돌리면 그 노드와 CPU 를 나눠 쓴다 -- 간섭을 빼려면 Raft 노드가
#     없는 호스트에서 이 스크립트를 돌릴 것 (홈이 NFS 라 그대로 실행된다).

set -uo pipefail

TRANSPORT="${1:-}"
case "$TRANSPORT" in
    rdma|tcp|tcp-ib) ;;
    *)
        printf 'usage: %s rdma|tcp|tcp-ib [출력디렉터리]\n' "$0" >&2
        exit 2
        ;;
esac

case "$TRANSPORT" in tcp) ADDR_NET=eth ;; *) ADDR_NET=ipoib ;; esac
CLIENT_TRANSPORT="$TRANSPORT"; [ "$TRANSPORT" = "tcp-ib" ] && CLIENT_TRANSPORT=tcp

REPO="$(cd "$(dirname "$0")/.." && pwd)"
OUTDIR="${2:-$REPO/csv/client_scaling_${TRANSPORT}_$(date +%m%d-%H%M%S)}"
BIN="${BIN:-$REPO/build}"

ADDRS="${ADDRS:-$(source "$REPO/env.sh" >/dev/null 2>&1 && build_cluster "$ADDR_NET" >/dev/null 2>&1 && echo "$ADDRS")}"
CLIENTS="${CLIENTS:-1 2 4 8 16 32 64}"
SIZES="${SIZES:-16384}"
# export SIZES="${SIZES:-256 1024 4096 16384 65536 262144}"
ENTRY_META=32
N="${N:-10000}"
REPS="${REPS:-3}"
TIMEOUT_S="${TIMEOUT_S:-15}"
READY_TIMEOUT_S="${READY_TIMEOUT_S:-120}"
RDMA_MAX="${RDMA_MAX:-$((4 * 1024 * 1024 + 168))}"
RING_BYTES="${RING_BYTES:-$((16 * 1024 * 1024))}"
WARMUP="${WARMUP:-1}"
WARMUP_SIZE="${WARMUP_SIZE:-4096}"
WARMUP_BATCH="${WARMUP_BATCH:-10}"
BUSY_WARN="${BUSY_WARN:-100}"

if [ "$WARMUP_SIZE" -le "$ENTRY_META" ]; then
    printf 'WARMUP_SIZE=%s must be > %s (entry header)\n' "$WARMUP_SIZE" "$ENTRY_META" >&2
    exit 2
fi
WARMUP_CMD=$(( WARMUP_SIZE - ENTRY_META ))
warmup_slot_bytes=$(( ((WARMUP_SIZE + 511) / 512) * 512 ))
WARMUP_N="${WARMUP_N:-$(( (RING_BYTES / warmup_slot_bytes) * 12 / 10 + 1 ))}"

CLIENT="$BIN/raft_client"

log()  { printf '\n=== %s\n' "$*"; }
ok()   { printf '  [ok]   %s\n' "$*"; }
warn() { printf '  [warn] %s\n' "$*"; }
fail() { printf '  [FAIL] %s\n' "$*"; }

size_label() {
    local b="$1"
    if [ "$b" -ge 1048576 ] && [ $((b % 1048576)) -eq 0 ]; then
        echo "$((b / 1048576))M"
    elif [ "$b" -ge 1024 ] && [ $((b % 1024)) -eq 0 ]; then
        echo "$((b / 1024))K"
    else
        echo "${b}B"
    fi
}

if [ ! -x "$CLIENT" ]; then
    fail "raft_client not found or not executable: $CLIENT"
    exit 1
fi

# ---------------------------------------------------------------------------
# 장벽 폴더와 정리: 중간에 끝나도(Ctrl-C, 에러) go 를 기다리는 클라이언트가 남지 않게
# ---------------------------------------------------------------------------
BAR="$(mktemp -d /tmp/raftscale.XXXXXX)" || exit 1
cleanup() {
    local p
    p="$(jobs -p)"
    if [ -n "$p" ]; then kill $p 2>/dev/null; fi
    rm -rf "$BAR"
}
trap cleanup EXIT
trap 'exit 130' INT TERM

mkdir -p "$OUTDIR" || exit 1

log "output -> $OUTDIR"
if (source "$REPO/env.sh" >/dev/null 2>&1 && record_io_pin "$OUTDIR/io_pin.txt"); then
    while IFS= read -r l; do log "io pin: $l"; done < "$OUTDIR/io_pin.txt"
fi
"$REPO/node_cfg.sh" raft_node > "$OUTDIR/node_args.txt" 2>&1
NPROC=$(nproc)
printf '  host      : %s (nproc %s)\n' "$(hostname)" "$NPROC"
printf '  addrs     : %s\n  transport : %s\n' "$ADDRS" "$TRANSPORT"
printf '  clients   : %s\n' "$CLIENTS"
printf '  n/client  : %s   batch: 1   reps: %s\n' "$N" "$REPS"
printf '  sizes     :%s\n' "$(for s in $SIZES; do printf ' %s' "$(size_label "$s")"; done)"
{
    printf 'host=%s nproc=%s\naddrs=%s\ntransport=%s\nclients=%s\nn_per_client=%s\nreps=%s\nsizes=%s\n' \
        "$(hostname)" "$NPROC" "$ADDRS" "$TRANSPORT" "$CLIENTS" "$N" "$REPS" "$SIZES"
} > "$OUTDIR/params.txt"

# 이 호스트에 Raft 노드가 떠 있는지 (머리 주석 (5))
if pgrep -x raft_node >/dev/null 2>&1; then
    warn "이 호스트($(hostname))에 raft_node 가 떠 있다 -- 클라이언트와 CPU 를 나눠 쓴다"
fi
for c in $CLIENTS; do
    if [ "$c" -gt "$NPROC" ]; then
        warn "clients=$c > nproc=$NPROC -- 스핀 클라이언트가 코어보다 많다 (머리 주석 (5))"
    fi
done

# ---------------------------------------------------------------------------
# 크기 검사 (size_latency_sweep.sh 와 같다)
# ---------------------------------------------------------------------------
SWEEP_SIZES=""
for size in $SIZES; do
    if [ "$size" -le "$ENTRY_META" ]; then
        warn "size=$(size_label "$size") <= entry header ${ENTRY_META}B -- skipping"
        continue
    fi
    if [ "$TRANSPORT" = "rdma" ]; then
        need=$(( size - ENTRY_META + 8 + 64 ))
        if [ "$need" -gt "$RDMA_MAX" ]; then
            warn "size=$(size_label "$size") -> rpc frame ~${need}B > RDMA_MAX=${RDMA_MAX}B -- skipping"
            continue
        fi
    fi
    SWEEP_SIZES="$SWEEP_SIZES $size"
done
SWEEP_SIZES="${SWEEP_SIZES# }"
if [ -z "$SWEEP_SIZES" ]; then
    fail "no sizes left to sweep"
    exit 1
fi

# ---------------------------------------------------------------------------
# preflight + 워밍업
# ---------------------------------------------------------------------------
log "preflight: commit-index"
naddrs=$(printf '%s\n' "$ADDRS" | tr ',' '\n' | grep -c '[^[:space:]]')
"$CLIENT" -addrs "$ADDRS" -op commit-index -transport "$CLIENT_TRANSPORT" \
    > "$OUTDIR/preflight.log" 2>&1
rc=$?
sed 's/^/       /' "$OUTDIR/preflight.log"
nreach=$(grep -c 'commit_index=' "$OUTDIR/preflight.log")
if [ $rc -ne 0 ] || [ "$nreach" -lt "$naddrs" ]; then
    fail "cluster not ready: $nreach/$naddrs nodes answered (rc=$rc)"
    exit 1
fi
ok "$nreach/$naddrs nodes answered"

if [ "$WARMUP" != "0" ]; then
    log "warmup: $WARMUP_N × ${WARMUP_SIZE}B entry (ring=${RING_BYTES}B, ~1.2 laps) -- discarded"
    "$CLIENT" -addrs "$ADDRS" -op apply -n "$WARMUP_N" -size "$WARMUP_CMD" \
        -batch "$WARMUP_BATCH" -timeout-s "$TIMEOUT_S" -transport "$CLIENT_TRANSPORT" \
        > "$OUTDIR/warmup.log" 2>&1
    if [ $? -ne 0 ]; then
        fail "warmup failed -- see $OUTDIR/warmup.log"
        tail -5 "$OUTDIR/warmup.log" | sed 's/^/       /'
        exit 1
    fi
    ok "$(grep '^applied ' "$OUTDIR/warmup.log" | tail -1)"
fi

CLIENTS_CSV="$OUTDIR/clients.csv"
RAW_CSV="$OUTDIR/raw.csv"
SUMMARY_CSV="$OUTDIR/summary.csv"
echo "transport,size_bytes,clients,rep,client_id,rc,srv_samples,srv_avg_us,wall_ms,client_us_per_cmd,busy_retries" > "$CLIENTS_CSV"
echo "transport,size_bytes,clients,rep,ok_clients,samples,srv_avg_us,client_us_per_cmd,elapsed_s,kops,ae_per_entry_batch,busy_retries" > "$RAW_CSV"

# ae-stats 두 파일에서 리더(ae_count 가 가장 많이 는 노드)의 엔트리/AE 를 낸다
ae_batch() {
    awk '
        FNR == NR { if (match($0, /ae_count=[0-9]+ ae_entries=[0-9]+/)) {
                        split(substr($0, RSTART, RLENGTH), f, /[= ]/); c0[$1] = f[2]; e0[$1] = f[4] } next }
        match($0, /ae_count=[0-9]+ ae_entries=[0-9]+/) {
            split(substr($0, RSTART, RLENGTH), f, /[= ]/)
            dc = f[2] - c0[$1]; de = f[4] - e0[$1]
            if (dc > best) { best = dc; bent = de }
        }
        END { if (best > 0) printf "%.2f", bent / best; else printf "" }
    ' "$1" "$2"
}

FAILED=0
POINTS=0

run_point() {
    local size="$1" nc="$2" rep="$3"
    local cmd=$(( size - ENTRY_META ))
    local d="$OUTDIR/s${size}-c${nc}-r${rep}"
    local go="$BAR/go"
    mkdir -p "$d"
    rm -f "$BAR"/go "$BAR"/go.ready.*

    "$CLIENT" -addrs "$ADDRS" -op ae-stats -transport "$CLIENT_TRANSPORT" > "$d/ae_before.txt" 2>&1

    local i pids=()
    for i in $(seq 1 "$nc"); do
        "$CLIENT" -addrs "$ADDRS" -op apply -n "$N" -size "$cmd" -batch 1 \
            -timeout-s "$TIMEOUT_S" -transport "$CLIENT_TRANSPORT" -start-file "$go" \
            > "$d/c$i.log" 2>&1 &
        pids+=($!)
    done

    # 모두 연결·리더 확인을 마칠 때까지 (일찍 죽은 클라이언트는 준비 파일을 못 남긴다)
    local n_ready=0 alive t
    for t in $(seq 1 $(( READY_TIMEOUT_S * 10 ))); do
        n_ready=$(find "$BAR" -maxdepth 1 -name 'go.ready.*' 2>/dev/null | wc -l)
        [ "$n_ready" -ge "$nc" ] && break
        alive=0
        for i in "${pids[@]}"; do kill -0 "$i" 2>/dev/null && alive=$((alive + 1)); done
        [ "$alive" -le "$n_ready" ] && break
        sleep 0.1
    done
    if [ "$n_ready" -lt "$nc" ]; then
        warn "clients=$nc rep=$rep -- 준비된 클라이언트 $n_ready/$nc 만으로 시작 ($d/c*.log 확인)"
    fi

    local t0 t1
    t0=$(date +%s.%N)
    touch "$go"
    local rcs=()
    for i in "${pids[@]}"; do wait "$i"; rcs+=($?); done
    t1=$(date +%s.%N)

    "$CLIENT" -addrs "$ADDRS" -op ae-stats -transport "$CLIENT_TRANSPORT" > "$d/ae_after.txt" 2>&1

    # 클라이언트별 파싱 (size_latency_sweep.sh 와 같은 줄)
    local tmp="$d/clients.part"
    : > "$tmp"
    local plog s_n s_avg wall_ms us busy
    for i in $(seq 1 "$nc"); do
        plog="$d/c$i.log"
        s_n=$(sed -n 's/^plain apply internal latency summary (n=\([0-9]*\) samples.*/\1/p' "$plog" | tail -1)
        s_avg=$(sed -n 's/^ *avg=\([0-9.]*\) .*/\1/p' "$plog" | tail -1)
        wall_ms=$(sed -n 's/^applied .*, \([0-9.]*\) ms total.*/\1/p' "$plog" | tail -1)
        us=$(sed -n 's/^applied .*, \([0-9.]*\) us\/command.*/\1/p' "$plog" | tail -1)
        busy=$(sed -n 's/^applied .*busy_retries=\([0-9]*\).*/\1/p' "$plog" | tail -1)
        printf '%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s\n' \
            "$TRANSPORT" "$size" "$nc" "$rep" "$i" "${rcs[$((i - 1))]}" \
            "$s_n" "$s_avg" "$wall_ms" "$us" "${busy:-0}" >> "$tmp"
    done
    cat "$tmp" >> "$CLIENTS_CSV"

    local nbad
    nbad=$(awk -F, '$6 != 0 || $7 == "" || $8 == "" { n++ } END { print n + 0 }' "$tmp")
    if [ "$nbad" -gt 0 ]; then
        fail "size=$(size_label "$size") clients=$nc rep=$rep -- 클라이언트 $nbad 개 실패 (rc!=0 또는 요약 없음), $d/c*.log"
    fi

    local elapsed aeb
    elapsed=$(awk -v a="$t0" -v b="$t1" 'BEGIN { printf "%.3f", b - a }')
    aeb=$(ae_batch "$d/ae_before.txt" "$d/ae_after.txt")

    # 지점 한 행: 성공한 클라이언트만 집계. srv_avg 는 표본 수 가중 (머리 주석 (1))
    local row
    row=$(awk -F, -v t="$TRANSPORT" -v s="$size" -v c="$nc" -v r="$rep" \
              -v el="$elapsed" -v n="$N" -v aeb="$aeb" '
        $6 == 0 && $7 != "" && $8 != "" {
            k++; ns += $7; wsum += $7 * $8
            cl += $10; busy += $11
            if ($9 > wmax) wmax = $9
        }
        END {
            if (k == 0 || wmax <= 0) exit 1
            # kops 분모 = 가장 늦게 끝난 클라이언트의 wall (머리 주석 (3)). el 은 참고용
            printf "%s,%s,%s,%s,%d,%d,%.2f,%.2f,%s,%.2f,%s,%d\n",
                   t, s, c, r, k, ns, wsum / ns, cl / k,
                   el, (k * n) / wmax, aeb, busy
        }' "$tmp") || { fail "size=$(size_label "$size") clients=$nc rep=$rep -- 성공한 클라이언트 없음"; return 1; }
    rm -f "$tmp"
    echo "$row" >> "$RAW_CSV"

    IFS=, read -r _ _ _ _ okc _ avg clu _ kops aebv bsum <<< "$row"
    printf '  size=%-4s c=%-3s rep=%s  ok=%-3s srv avg=%8s us  client=%8s us/cmd  %7s kops  ae/batch=%-6s busy=%s\n' \
        "$(size_label "$size")" "$nc" "$rep" "$okc" "$avg" "$clu" "$kops" "${aebv:--}" "$bsum"
    if [ "$bsum" -gt "$BUSY_WARN" ]; then
        warn "busy_retries=$bsum > $BUSY_WARN -- busy 대기가 srv_* 에서 빠졌다 (머리 주석 (2))"
    fi
    [ "$nbad" -gt 0 ] && return 1
    return 0
}

for size in $SWEEP_SIZES; do
    log "sweep: entry $(size_label "$size") (cmd $(( size - ENTRY_META ))B), clients = $CLIENTS"
    for rep in $(seq 1 "$REPS"); do
        for nc in $CLIENTS; do
            [ "$POINTS" -gt 0 ] && sleep 1   # 지점 사이 1초 쉼 (앞 지점 연결 정리)
            POINTS=$((POINTS + 1))
            run_point "$size" "$nc" "$rep" || FAILED=$((FAILED + 1))
        done
        sleep 1
    done
done

# ---------------------------------------------------------------------------
# 요약: (size, clients) 별 반복 평균
# ---------------------------------------------------------------------------
echo "transport,size_bytes,size_label,clients,reps,srv_avg_us,client_us_per_cmd,kops,ae_per_entry_batch,busy_total" > "$SUMMARY_CSV"
for size in $SWEEP_SIZES; do
    for nc in $CLIENTS; do
        awk -F, -v s="$size" -v c="$nc" -v lbl="$(size_label "$size")" '
            NR > 1 && $2 == s && $3 == c {
                k++; t = $1; avg += $7
                cl += $8; kops += $10; busy += $12
                if ($11 != "") { na++; aeb += $11 }
            }
            END {
                if (k == 0) exit
                printf "%s,%s,%s,%s,%d,%.2f,%.2f,%.2f,%s,%d\n",
                       t, s, lbl, c, k, avg / k, cl / k, kops / k,
                       (na ? sprintf("%.2f", aeb / na) : ""), busy
            }' "$RAW_CSV" >> "$SUMMARY_CSV"
    done
done

log "summary (server-side latency, mean of reps)"
column -t -s, "$SUMMARY_CSV" | sed 's/^/  /'

log "done"
printf '  points   : %d run, %d failed\n' "$POINTS" "$FAILED"
printf '  clients  : %s\n  raw      : %s\n  summary  : %s\n' "$CLIENTS_CSV" "$RAW_CSV" "$SUMMARY_CSV"

[ "$FAILED" -gt 0 ] && exit 1
exit 0
