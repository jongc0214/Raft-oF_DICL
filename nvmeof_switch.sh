#!/usr/bin/env bash
#
# nvmeof_switch.sh -- NVMe-oF initiator 전송(tcp|rdma) 전환 / 상태 확인
#
# 이 호스트(initiator)의 볼륨 하나를 끊고 다른 전송으로 다시 붙인 뒤
# /mnt/raftvol 에 다시 마운트한다. 노드마다 따로 실행해야 한다.
#
#   sudo ./nvmeof_switch.sh status
#   sudo ./nvmeof_switch.sh tcp  [-n NQN | --all-members] [-i QUEUES] [-d EXPECT_DEV] [--dry-run] [--force]
#   sudo ./nvmeof_switch.sh rdma [-n NQN | --all-members] [-i QUEUES] [-d EXPECT_DEV] [--dry-run] [--force]
#   sudo ./nvmeof_switch.sh down --all-members [--dry-run]
#
#   down (2026-11-17): 멤버 볼륨을 umount 하고 전부 끊는다 (타깃을 내리기 전에. SPDK 타깃 교체 등).
#   --all-members 로 다시 붙일 때 $MNT 가 비어 있으면 이 호스트 자기 볼륨(eternityN -> node N 의 POOL nqn)을
#   마운트한다.
#   SPDK 타깃 (11-17, spdk_target.sh): RDMA_PORT=4421 로 준다 -- sudo RDMA_PORT=4421 ./nvmeof_switch.sh rdma --all-members --force
#
#   망 (11-16): NVMe/TCP 는 NET 이 정한다. NET=eth(기본) -> 115.145.173.243:4421 (TCP 본 실험),
#   NET=ipoib -> 10.0.0.91:4421 (tcp-ib). RDMA 는 늘 10.0.0.91:4420. 타깃 포트는 eternitystorage 의
#   nvmet_tcp_port.sh up 이 만든다. sudo 가 환경변수를 지우므로 sudo NET=ipoib TOPO=3 ./... 처럼 넘긴다.
#
#   -n NQN         대상 subsystem NQN. 생략하면 자동 결정 (순서):
#                    1) /mnt/raftvol 에 마운트된 장치의 subsystem
#                    2) 연결된 fabrics 컨트롤러가 하나뿐일 때 그것
#                    3) 이전에 성공한 값 (STATE_FILE, 기본 /var/lib/nvmeof_switch.nqn)
#                    4) 호스트명 끝 숫자 N -> nodeN (target discovery 에 있을 때만, 휴리스틱)
#   -i QUEUES      nvme connect -i 값 (A/B 비교 시 고정할 것)
#   -d EXPECT_DEV  재연결 후 마운트된 장치가 이 값과 다르면 경고
#   --dry-run      실행할 명령만 출력
#   --force        이미 목표 전송이어도 재연결
#   --all-members  env.sh 의 NODES(TOPO) 멤버 볼륨 전부를 전환한다 (push/pull 은 모든 멤버 볼륨이
#                  붙어 있어야 한다). /mnt/raftvol 에 마운트된 볼륨만 umount/mount 하고 나머지는
#                  다시 붙이기만 한다. 붙어 있지 않던 멤버는 새로 붙인다.
#
# 환경변수: MNT(/mnt/raftvol) NET(eth|ipoib) TCP_ADDR RDMA_ADDR TCP_PORT(4421) RDMA_PORT(4420)
#           QUEUES(8, 전 호스트 통일) STATE_FILE TOPO/NODES(--all-members)
#
# 전환한 뒤에는 큐->CPU 배치가 바뀌므로 ./scripts/probe_io_queues.sh 를 다시 돌릴 것.
#
# 사전 조건: 이 볼륨을 쓰는 프로세스(raft_node, braft, hashicorp 등)를 먼저 멈출 것.
#           /mnt/raftvol 이 busy 면 umount 전에 중단한다.

set -euo pipefail

MNT="${MNT:-/mnt/raftvol}"
NET="${NET:-eth}"
case "$NET" in
    eth)   TCP_ADDR="${TCP_ADDR:-115.145.173.243}" ;;
    ipoib) TCP_ADDR="${TCP_ADDR:-10.0.0.91}" ;;
    *) echo "ERROR: NET 은 eth|ipoib: $NET" >&2; exit 1 ;;
esac
RDMA_ADDR="${RDMA_ADDR:-10.0.0.91}"
TCP_PORT="${TCP_PORT:-4421}"
RDMA_PORT="${RDMA_PORT:-${PORT:-4420}}"
# QUEUES="${QUEUES:-8}"
QUEUES="${QUEUES:-1}"
ALL=0
STATE_FILE="${STATE_FILE:-/var/lib/nvmeof_switch.nqn}"
NQN_SRC=""

NQN=""
EXPECT_DEV=""
DRY=0
FORCE=0

die() { echo "ERROR: $*" >&2; exit 1; }

usage() { sed -n '2,/^[^#]/{/^#/p}' "$0" | sed 's/^# \{0,1\}//'; exit 1; }

run() {
    echo "+ $*"
    if [[ $DRY -eq 0 ]]; then "$@"; fi
}

# fabrics(tcp/rdma) 컨트롤러 목록: ctrl transport address subsysnqn queues
fabric_ctrls() {
    local c t
    for c in /sys/class/nvme/nvme*; do
        [[ -r "$c/transport" ]] || continue
        t="$(<"$c/transport")"
        [[ "$t" == tcp || "$t" == rdma ]] || continue
        printf '%s %s %s %s %s\n' "$(basename "$c")" "$t" \
            "$(<"$c/address")" "$(<"$c/subsysnqn")" \
            "$(cat "$c/queue_count" 2>/dev/null || echo -)"
    done
}

# subsysnqn 에 속한 namespace 블록 장치 이름들
find_ns() {
    local nqn="$1" sub d
    for sub in /sys/class/nvme-subsystem/*; do
        [[ -r "$sub/subsysnqn" ]] || continue
        [[ "$(<"$sub/subsysnqn")" == "$nqn" ]] || continue
        for d in "$sub"/nvme*n*; do
            [[ -e "$d" ]] && basename "$d"
        done
    done
}

status() {
    printf '%-7s %-5s %-6s %-12s %s\n' CTRL TRANS QUEUES NQN ADDRESS
    fabric_ctrls | while read -r ctrl t addr nqn q; do
        printf '%-7s %-5s %-6s %-12s %s\n' "$ctrl" "$t" "$q" "$nqn" "$addr"
    done
    local src
    src="$(findmnt -no SOURCE "$MNT" 2>/dev/null || true)"
    echo "mount $MNT : ${src:-<not mounted>}"
}

# 장치(블록 디바이스 이름) -> 그 장치가 속한 subsysnqn
nqn_of_dev() {
    local dev="$1" sub d
    for sub in /sys/class/nvme-subsystem/*; do
        [[ -r "$sub/subsysnqn" ]] || continue
        for d in "$sub"/nvme*n*; do
            if [[ -e "$d" && "$(basename "$d")" == "$dev" ]]; then
                cat "$sub/subsysnqn"
                return 0
            fi
        done
    done
    return 1
}

# target 이 노출 중인 subsystem NQN 목록 (tcp 먼저, 안 되면 rdma)
discover_nqns() {
    {
        nvme discover -t tcp  -a "$TCP_ADDR"  -s "$TCP_PORT" 2>/dev/null ||
        nvme discover -t rdma -a "$RDMA_ADDR" -s "$RDMA_PORT" 2>/dev/null || true
    } | awk '/^subnqn:/ {print $2}' | grep -v '^nqn\.2014-08\.org\.nvmexpress\.discovery$' || true
}

# NQN 결정 순서: -n > /mnt/raftvol 장치 > fabrics 컨트롤러가 하나 > 저장값 > 호스트명 규칙
pick_nqn() {
    local src base nqns count host num cand
    if [[ -n "$NQN" ]]; then NQN_SRC="-n 인자"; return 0; fi

    src="$(findmnt -no SOURCE "$MNT" 2>/dev/null || true)"
    if [[ -n "$src" ]]; then
        base="$(basename "$src")"; base="${base%p[0-9]*}"
        if cand="$(nqn_of_dev "$base")" && [[ -n "$cand" ]]; then
            NQN="$cand"; NQN_SRC="$MNT 에 마운트된 장치($base)"; return 0
        fi
    fi

    nqns="$(fabric_ctrls | awk '{print $4}' | sort -u)"
    count="$(printf '%s\n' "$nqns" | grep -c . || true)"
    if [[ "$count" -eq 1 ]]; then
        NQN="$nqns"; NQN_SRC="연결된 fabrics 컨트롤러가 하나"; return 0
    fi

    # 연결이 없거나 모호: 이전에 성공한 값
    if [[ -r "$STATE_FILE" ]] && cand="$(head -n1 "$STATE_FILE")" && [[ -n "$cand" ]]; then
        NQN="$cand"; NQN_SRC="저장값($STATE_FILE)"; return 0
    fi

    # 마지막 수단: 호스트명 끝 숫자 -> nodeN, 단 target discovery 에 있을 때만 채택 (휴리스틱)
    host="${NVMEOF_HOST:-$(hostname -s)}"
    if [[ "$host" =~ ([0-9]+)$ ]]; then
        num="${BASH_REMATCH[1]}"
        if discover_nqns | grep -qx "node${num}"; then
            NQN="node${num}"; NQN_SRC="호스트명 규칙($host -> node${num}, 휴리스틱)"; return 0
        fi
    fi

    echo "NQN 을 자동으로 정하지 못했다. target 이 노출 중인 NQN:" >&2
    discover_nqns | sed 's/^/  /' >&2
    die "-n NQN 으로 한 번 지정하라 (성공하면 다음부터 저장값을 쓴다)."
}

switch_to() {
    local target="$1" addr port cur curaddr src base uuid i newsrc ownmnt=1 d

    case "$target" in
        tcp)  addr="$TCP_ADDR"; port="$TCP_PORT" ;;
        rdma) addr="$RDMA_ADDR"; port="$RDMA_PORT" ;;
    esac

    [[ $EUID -eq 0 ]] || die "root 로 실행하라 (sudo)."
    command -v nvme >/dev/null || die "nvme-cli 가 없다."

    pick_nqn
    echo "target=$target addr=$addr:$port nqn=$NQN queues=${QUEUES:-<default>}"
    echo "NQN 결정 근거: $NQN_SRC"

    cur="$(fabric_ctrls | awk -v n="$NQN" '$4==n {print $2}' | sort -u | tr '\n' ' ')"
    curaddr="$(fabric_ctrls | awk -v n="$NQN" '$4==n {print $3}' | sort -u | tr '\n' ' ')"
    echo "current transport(s) for $NQN: ${cur:-<none>} ${curaddr}"
    # 전송만이 아니라 주소(망)까지 같아야 "이미 목표" 다 (tcp 이더넷 <-> tcp IPoIB 전환)
    if [[ "$cur" == "$target " && "$curaddr" == "traddr=$addr,trsvcid=$port"* && $FORCE -eq 0 ]]; then
        echo "이미 $target $addr:$port 이다 (--force 로 재연결)."
        [[ $ALL -eq 1 ]] || status
        return 0
    fi

    # 사전 점검(읽기 전용): 목표 전송으로 이 NQN 이 실제로 보이는지 먼저 확인한다.
    # 안 보이면 끊은 뒤 못 붙는 사고가 나므로 umount/disconnect 전에 중단한다.
    local seen
    seen="$(nvme discover -t "$target" -a "$addr" -s "$port" 2>/dev/null |
            awk '/^subnqn:/ {print $2}' || true)"
    if ! printf '%s\n' "$seen" | grep -qx "$NQN"; then
        echo "target $addr:$port ($target) 에서 보이는 NQN:" >&2
        printf '%s\n' "$seen" | grep -v '^$' | sed 's/^/  /' >&2
        die "$NQN 이 $target 으로 노출되지 않는다. 아무것도 끊지 않았다. (스토리지: nvmet_tcp_port.sh up)"
    fi
    echo "preflight OK: $NQN 이 $target($addr:$port) 에서 보인다."

    src="$(findmnt -no SOURCE "$MNT" 2>/dev/null || true)"
    uuid=""
    if [[ -n "$src" ]]; then
        # 마운트된 장치가 이 NQN 의 것인지 확인한다 (엉뚱한 볼륨을 끊지 않기 위해)
        base="$(basename "$src")"
        base="${base%p[0-9]*}"
        if ! find_ns "$NQN" | grep -qx "$base"; then
            [[ $ALL -eq 1 ]] || die "$MNT 의 장치($src)가 NQN=$NQN 의 namespace 가 아니다. -n 을 확인하라."
            ownmnt=0   # --all-members: 마운트는 다른 멤버 볼륨 -- 이 볼륨은 다시 붙이기만 한다
            src=""
        fi
    fi
    # 마운트되지 않은 namespace 도 raw 로 쓰는 프로세스(push 모드 raft_node, blockcopy)가 있으면 멈춘다
    for d in $(find_ns "$NQN"); do
        if command -v fuser >/dev/null && fuser -s "/dev/$d" 2>/dev/null; then
            fuser -v "/dev/$d" >&2 || true
            die "/dev/$d ($NQN) 를 쓰는 프로세스가 있다. 먼저 멈춰라."
        fi
    done
    if [[ -n "$src" ]]; then
        uuid="$(blkid -s UUID -o value "$src" 2>/dev/null || true)"
        echo "mount source=$src uuid=${uuid:-<none>}"

        if command -v fuser >/dev/null && fuser -m "$MNT" >/dev/null 2>&1; then
            echo "$MNT 을 사용 중인 프로세스:" >&2
            fuser -vm "$MNT" >&2 || true
            die "먼저 노드 프로세스를 멈춰라."
        fi
        run umount "$MNT"
    elif [[ $ownmnt -eq 0 ]]; then
        echo "$MNT 에는 다른 멤버 볼륨이 마운트돼 있다 (이 볼륨은 재연결만 한다)."
    else
        echo "$MNT 는 마운트돼 있지 않다 (재연결만 한다)."
    fi

    [[ -n "$cur" ]] && run nvme disconnect -n "$NQN"
    run modprobe nvme-fabrics
    run modprobe "nvme-$target"

    local cmd=(nvme connect -t "$target" -a "$addr" -s "$port" -n "$NQN")
    [[ -n "$QUEUES" ]] && cmd+=(-i "$QUEUES")
    run "${cmd[@]}"

    if [[ $DRY -eq 1 ]]; then
        echo "(dry-run) 장치 대기, 마운트, 검증은 생략"
        return 0
    fi

    # 새 namespace 장치가 나타날 때까지 대기
    newsrc=""
    for i in $(seq 1 40); do
        newsrc="$(find_ns "$NQN" | head -n1 || true)"
        if [[ -n "$newsrc" && -b "/dev/$newsrc" ]]; then break; fi
        sleep 0.5
    done
    [[ -n "$newsrc" ]] || die "연결 후 $NQN 의 장치를 찾지 못했다."
    echo "new device: /dev/$newsrc"

    if [[ -n "$src" ]]; then
        if [[ -n "$uuid" ]]; then
            run mount -U "$uuid" "$MNT"
        else
            run mount "/dev/$newsrc" "$MNT"
        fi
    fi

    [[ $ownmnt -eq 1 && -n "$src" ]] && { printf '%s\n' "$NQN" > "$STATE_FILE" 2>/dev/null || true; }
    [[ $ALL -eq 1 ]] && return 0

    echo
    echo "=== 검증 ==="
    status
    echo "다음: ./scripts/probe_io_queues.sh 를 다시 돌린다 (재연결로 큐->CPU 배치가 바뀐다)"
    if [[ -n "$EXPECT_DEV" ]]; then
        local now
        now="$(findmnt -no SOURCE "$MNT" 2>/dev/null || true)"
        if [[ "$now" != "$EXPECT_DEV" ]]; then
            echo "WARNING: 마운트 장치($now) 가 기대값($EXPECT_DEV)과 다르다." >&2
            echo "         env.sh 의 DEVICE / 클러스터 spec 의 device_path 를 확인하라." >&2
        fi
    fi
}

[[ $# -ge 1 ]] || usage
CMD="$1"; shift

while [[ $# -gt 0 ]]; do
    case "$1" in
        -n) NQN="${2:?-n 값 필요}"; shift 2 ;;
        -i) QUEUES="${2:?-i 값 필요}"; shift 2 ;;
        -d) EXPECT_DEV="${2:?-d 값 필요}"; shift 2 ;;
        --dry-run) DRY=1; shift ;;
        --force) FORCE=1; shift ;;
        --all-members) ALL=1; shift ;;
        *) usage ;;
    esac
done

# --all-members: env.sh 의 NODES 순서대로 멤버 nqn 전부
switch_all() {
    local target="$1" nqns n
    [[ -z "$NQN" ]] || die "--all-members 와 -n 은 같이 쓸 수 없다"
    nqns="$(source "$(dirname "$0")/env.sh" >/dev/null 2>&1; for id in $NODES; do _pool_field "$id" 3; done)"
    [[ -n "$nqns" ]] || die "env.sh 에서 멤버 nqn 을 얻지 못했다 (TOPO/NODES 확인)"
    echo "members ($NET): $(echo $nqns)"
    [[ $DRY -eq 1 ]] || umount_if_stale
    for n in $nqns; do
        echo
        echo "---- $n ----"
        NQN="$n"; NQN_SRC="--all-members"
        switch_to "$target"
    done
    mount_own_if_empty
    echo
    echo "=== 검증 ==="
    status
    echo "다음: ./scripts/probe_io_queues.sh 를 다시 돌린다 (재연결로 큐->CPU 배치가 바뀐다)"
}

# $MNT 의 장치가 사라졌으면(stale) 먼저 umount 한다 (11-17).
#   마운트한 채로 컨트롤러가 끊기면(타깃 재시작, ctrl_loss_tmo, 마운트 중 disconnect) 다시 붙을 때
#   커널이 새 namespace head(nvmeXn2 ...)를 만들고 마운트는 사라진 head 에 남는다. 그 장치는 어느
#   subsystem 에도 안 보여서 아래 경로들이 "멤버 볼륨이 아니다" 로 건너뛰고 stale 마운트가 계속 남았다.
umount_if_stale() {
    local src
    src="$(findmnt -no SOURCE "$MNT" 2>/dev/null || true)"
    [[ -n "$src" && ! -b "$src" ]] || return 0
    echo "WARN: $MNT 이 사라진 장치 $src 에 마운트돼 있다 (stale). umount 한다."
    if command -v fuser >/dev/null && fuser -m "$MNT" >/dev/null 2>&1; then
        fuser -vm "$MNT" >&2 || true
        die "$MNT 을 쓰는 프로세스가 있다. 먼저 노드를 멈춰라 (./stop_node.sh)."
    fi
    run umount "$MNT" || run umount -l "$MNT"
}

member_nqns() {
    (source "$(dirname "$0")/env.sh" >/dev/null 2>&1; for id in $NODES; do _pool_field "$id" 3; done)
}

# $MNT 가 비어 있으면 이 호스트 자기 볼륨을 마운트한다 (down 뒤에 다시 붙인 경우)
mount_own_if_empty() {
    local host num nqn d
    findmnt -no SOURCE "$MNT" >/dev/null 2>&1 && return 0
    host="${NVMEOF_HOST:-$(hostname -s)}"
    [[ "$host" =~ ([0-9]+)$ ]] || { echo "$MNT 비어 있음: 호스트명에서 node id 를 못 얻어 마운트하지 않는다"; return 0; }
    num="${BASH_REMATCH[1]}"
    nqn="$(source "$(dirname "$0")/env.sh" >/dev/null 2>&1
           for id in $NODES; do [[ "$id" == "$num" ]] && _pool_field "$id" 3; done; true)"
    [[ -n "$nqn" ]] || { echo "$MNT 비어 있음: node $num 은 멤버가 아니라 마운트하지 않는다"; return 0; }
    d="$(find_ns "$nqn" | head -n1 || true)"
    [[ -n "$d" ]] || die "자기 볼륨 $nqn 의 장치가 없다"
    run mount "/dev/$d" "$MNT"
    [[ $DRY -eq 1 ]] || printf '%s\n' "$nqn" > "$STATE_FILE" 2>/dev/null || true
}

# down --all-members: 멤버 볼륨을 umount 하고 전부 끊는다
down_all() {
    local nqns n src base d
    [[ $EUID -eq 0 ]] || die "root 로 실행하라 (sudo)."
    [[ $ALL -eq 1 && -z "$NQN" ]] || die "down 은 --all-members 로만 쓴다"
    nqns="$(member_nqns)"
    [[ -n "$nqns" ]] || die "env.sh 에서 멤버 nqn 을 얻지 못했다 (TOPO/NODES 확인)"
    echo "members: $(echo $nqns)"
    [[ $DRY -eq 1 ]] || umount_if_stale
    src="$(findmnt -no SOURCE "$MNT" 2>/dev/null || true)"
    if [[ -n "$src" ]]; then
        base="$(basename "$src")"; base="${base%p[0-9]*}"
        n="$(nqn_of_dev "$base" || true)"
        if printf '%s\n' $nqns | grep -qx "${n:-//}"; then
            if command -v fuser >/dev/null && fuser -m "$MNT" >/dev/null 2>&1; then
                fuser -vm "$MNT" >&2 || true
                die "$MNT 을 쓰는 프로세스가 있다. 먼저 노드를 멈춰라 (./stop_node.sh)."
            fi
            run umount "$MNT"
        else
            echo "$MNT 의 $src 는 멤버 볼륨이 아니다 (그대로 둔다)."
        fi
    fi
    for n in $nqns; do
        for d in $(find_ns "$n"); do
            if command -v fuser >/dev/null && fuser -s "/dev/$d" 2>/dev/null; then
                fuser -v "/dev/$d" >&2 || true
                die "/dev/$d ($n) 를 쓰는 프로세스가 있다. 먼저 멈춰라."
            fi
        done
        if fabric_ctrls | awk -v n="$n" '$4==n {f=1} END {exit !f}'; then
            run nvme disconnect -n "$n"
        else
            echo "$n: 연결 없음"
        fi
    done
    echo
    status
}

case "$CMD" in
    status)    status ;;
    down)      down_all ;;
    tcp|rdma)  if [[ $ALL -eq 1 ]]; then switch_all "$CMD"; else switch_to "$CMD"; fi ;;
    *)         usage ;;
esac