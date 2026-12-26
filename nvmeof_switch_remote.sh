#!/usr/bin/env bash
#
# nvmeof_switch_remote.sh -- 분산 스토리지 구성의 NVMe-oF initiator 설정 (컴퓨트 호스트에서 실행)
#
#   sudo ./nvmeof_switch_remote.sh status [rdma|tcp-ib|tcp]
#   sudo ./nvmeof_switch_remote.sh up [rdma|tcp-ib|tcp] [--mkfs] [--dry-run]
#   sudo ./nvmeof_switch_remote.sh down [--dry-run]
#
# 전송 (start_node.sh 3번째 인자와 같은 이름, DECISIONS.md D25. 기본 rdma):
#   rdma   = NVMe/RDMA, IPoIB 주소 (REMOTE_ADDR)
#   tcp-ib = NVMe/TCP,  IPoIB 주소 (REMOTE_ADDR)
#   tcp    = NVMe/TCP,  이더넷 주소 (REMOTE_ADDR_ETH, 1GbE -- /home NFS 와 같은 링크)
#   타깃에 그 전송·주소의 listener 가 있어야 한다 (nvmf_subsystem_add_listener -t tcp|rdma -a <주소> -s PORT,
#   discovery 도). up 은 다른 전송·주소로 붙은 연결을 끊고 다시 붙이므로 전송을 바꿀 때 down 은 필요 없다.
#
# 배치 (2026-11-30): 멤버 볼륨마다 스토리지 호스트가 다르다 (아래 REMOTE_ADDR).
#   node4 -> eternity1 10.0.0.1, node5 -> eternity2 10.0.0.2, node6 -> eternity3 10.0.0.3 (SPDK, rdma, PORT)
#   타깃(SPDK)은 각 스토리지 호스트에서 직접 올린다. subsystem NQN 은 env.sh POOL 의 nqn
#   (nqn.2016-06.io.spdk:nodeN) 과 같아야 하고, 같은 주소:포트에 discovery listener 가 있어야
#   사전 점검(nvme discover)이 된다.
#
# up   : 멤버(NODES) 볼륨을 전부 원격 주소로 붙인다 (push 는 모든 멤버 볼륨이 붙어 있어야 한다).
#        같은 NQN 이 다른 주소(eternitystorage 등)에 붙어 있으면 먼저 끊는다 -- NQN 이 같아서 둘이
#        동시에 붙으면 커널이 한 subsystem 으로 묶으려 한다.
#        끝으로 이 호스트 자기 볼륨(eternityN -> node N)을 $MNT 에 마운트한다.
#        --mkfs : 자기 볼륨을 새로 mkfs.ext4 한다 (처음 한 번. ext4 가 없으면 이것 없이는 멈춘다).
#                 lazy init 을 끄고 만든다 -- 백그라운드 inode 테이블 초기화가 측정에 섞이지 않게.
# down : $MNT 의 멤버 볼륨을 umount 하고, 원격 주소로 붙은 멤버 연결을 끊는다.
#        eternitystorage 로 되돌리기: sudo RDMA_PORT=4421 ./nvmeof_switch.sh rdma --all-members --force
#
# 환경변수 (sudo 가 지우므로 sudo QUEUES=8 ./... 처럼 넘긴다):
#   PORT(4421) QUEUES(1, nvme connect -i -- 전 호스트 통일) MNT(/mnt/raftvol) TOPO/NODES(env.sh, 기본 4 5 6)
#
# 사전 조건: raft_node 등 볼륨을 쓰는 프로세스를 먼저 멈출 것 (쓰고 있으면 아무것도 끊지 않고 멈춘다).
# 재연결 뒤 큐->CPU 배치가 바뀌므로 ./scripts/probe_io_queues.sh 를 다시 돌릴 것.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck disable=SC1091
source "$SCRIPT_DIR/env.sh" >/dev/null

PORT="${PORT:-4421}"
QUEUES="${QUEUES:-1}"
MNT="${MNT:-/mnt/raftvol}"
# node id -> 그 볼륨의 스토리지 호스트. rdma/tcp-ib 는 IPoIB, tcp 는 이더넷 (두 표는 같은 호스트여야 한다)
declare -A REMOTE_ADDR=([4]=10.0.0.1 [5]=10.0.0.2 [6]=10.0.0.3)
declare -A REMOTE_ADDR_ETH=([4]=115.145.173.242 [5]=115.145.173.244 [6]=115.145.173.245)

DRY=0
MKFS=0
MODE=rdma   # rdma|tcp-ib|tcp (명령 인자)
NVT=rdma    # nvme 전송: MODE 가 rdma 면 rdma, 아니면 tcp
SQFLOW_OPT= # tcp 면 --disable-sqflow: 타깃이 C2H 데이터에 SUCCESS 를 실어 보내 응답 캡슐을 생략한다.
            #   SPDK 타깃 zero-copy 송신은 ACK 가 와야 응답 캡슐을 보내는데, 2KB 미만 읽기는 호스트가
            #   ACK 를 40ms 미뤄 읽기마다 40ms 가 붙었다 (2026-12-21, lib/nvmf/tcp.c:2964).

die()  { echo "ERROR: $*" >&2; exit 1; }
run()  { echo "+ $*"; if [[ $DRY -eq 0 ]]; then "$@"; fi; }
usage() { sed -n '2,/^[^#]/{/^#/p}' "$0" | sed 's/^# \{0,1\}//'; exit 1; }

nqn_of()  { _pool_field "$1" 3; }
# 이번 MODE 에서 node <id> 를 붙일 주소
addr_of() {
    if [[ "$MODE" == tcp ]]; then echo "${REMOTE_ADDR_ETH[$1]:-}"; else echo "${REMOTE_ADDR[$1]:-}"; fi
}
# node <id> 의 스토리지 주소 전부 (down 용: 어느 전송으로 붙었든 끊는다)
addrs_all_of() { echo "${REMOTE_ADDR[$1]:-} ${REMOTE_ADDR_ETH[$1]:-}"; }

# <nqn> 의 fabrics 컨트롤러: "ctrl transport address"
ctrls_of() {
    local c t
    for c in /sys/class/nvme/nvme*; do
        [[ -r "$c/subsysnqn" && -r "$c/transport" ]] || continue
        [[ "$(<"$c/subsysnqn")" == "$1" ]] || continue
        t="$(<"$c/transport")"
        [[ "$t" == rdma || "$t" == tcp ]] || continue
        printf '%s %s %s\n' "${c##*/}" "$t" "$(<"$c/address")"
    done
}

# <nqn> 의 namespace 블록 장치 이름들
ns_of() {
    local s d
    for s in /sys/class/nvme-subsystem/*; do
        [[ -r "$s/subsysnqn" && "$(<"$s/subsysnqn")" == "$1" ]] || continue
        for d in "$s"/nvme*n*; do [[ -e "$d" ]] && basename "$d"; done
    done
    return 0
}

# 블록 장치 이름 -> subsysnqn
nqn_of_dev() {
    local s d
    for s in /sys/class/nvme-subsystem/*; do
        [[ -r "$s/subsysnqn" ]] || continue
        for d in "$s"/nvme*n*; do
            [[ -e "$d" && "$(basename "$d")" == "$1" ]] && { cat "$s/subsysnqn"; return 0; }
        done
    done
    return 1
}

# node <id> 볼륨이 이미 이번 전송($NVT)·주소 하나에만 붙어 있으면 0
at_remote_only() {
    local id="$1" nqn addr ctrl t a ok=0 other=0
    nqn="$(nqn_of "$id")"; addr="$(addr_of "$id")"
    while read -r ctrl t a; do
        [[ -n "$ctrl" ]] || continue
        if [[ "$t" == "$NVT" && "$a" == "traddr=$addr,trsvcid=$PORT"* ]]; then ok=1; else other=1; fi
    done < <(ctrls_of "$nqn")
    [[ $ok -eq 1 && $other -eq 0 ]]
}

# 마운트 말고 raw 로 쓰는 프로세스(push 모드 raft_node 등)가 있으면 멈춘다
check_ns_unused() {
    local d
    for d in $(ns_of "$1"); do
        if command -v fuser >/dev/null && fuser -s "/dev/$d" 2>/dev/null; then
            fuser -v "/dev/$d" >&2 || true
            die "/dev/$d ($1) 를 쓰는 프로세스가 있다. 먼저 멈춰라 (./stop_node.sh). 아무것도 끊지 않았다."
        fi
    done
}

umount_mnt() {
    if command -v fuser >/dev/null && fuser -m "$MNT" >/dev/null 2>&1; then
        fuser -vm "$MNT" >&2 || true
        die "$MNT 을 쓰는 프로세스가 있다. 먼저 노드를 멈춰라 (./stop_node.sh)."
    fi
    run umount "$MNT"
}

# $MNT 에 마운트된 멤버 볼륨의 node id (없거나 멤버가 아니면 빈 값)
mounted_member() {
    local src base n id
    src="$(findmnt -no SOURCE "$MNT" 2>/dev/null || true)"
    [[ -n "$src" ]] || return 0
    base="$(basename "$src")"; base="${base%p[0-9]*}"
    n="$(nqn_of_dev "$base" || true)"
    for id in $NODES; do [[ "$(nqn_of "$id")" == "$n" ]] && echo "$id"; done
    return 0
}

# 마운트한 채로 컨트롤러가 끊긴 경우: 사라진 장치에 마운트가 남는다 (nvmeof_switch.sh 와 같은 처리)
umount_if_stale() {
    local src
    src="$(findmnt -no SOURCE "$MNT" 2>/dev/null || true)"
    [[ -n "$src" && ! -b "$src" ]] || return 0
    echo "WARN: $MNT 이 사라진 장치 $src 에 마운트돼 있다 (stale). umount 한다."
    umount_mnt
}

my_id() {
    local host
    host="$(hostname -s)"
    [[ "$host" =~ ([0-9]+)$ ]] || die "호스트명($host)에서 node id 를 못 얻었다"
    echo "${BASH_REMATCH[1]}"
}

status() {
    local id nqn addr ctrl t a q
    echo "mode $MODE (nvme $NVT)  port $PORT  queues(up) $QUEUES  members: $NODES"
    for id in $NODES; do
        nqn="$(nqn_of "$id")"; addr="$(addr_of "$id")"
        echo "node$id  $nqn  want $NVT ${addr:-<REMOTE_ADDR 없음>}:$PORT  dev=$(echo $(ns_of "$nqn"))"
        while read -r ctrl t a; do
            [[ -n "$ctrl" ]] || continue
            q="$(cat "/sys/class/nvme/$ctrl/queue_count" 2>/dev/null || echo -)"
            echo "    $ctrl $t queues=$q $a"
        done < <(ctrls_of "$nqn")
    done
    echo "mount $MNT : $(findmnt -no SOURCE "$MNT" 2>/dev/null || echo '<not mounted>')"
}

up() {
    local me id nqn addr seen todo=() mid dev fs i
    [[ $EUID -eq 0 || $DRY -eq 1 ]] || die "root 로 실행하라 (sudo)."
    command -v nvme >/dev/null || die "nvme-cli 가 없다."
    me="$(my_id)"
    is_valid_id "$me" || die "이 호스트(node $me)는 멤버가 아니다 (NODES=$NODES)"
    for id in $NODES; do
        [[ -n "$(addr_of "$id")" ]] || die "node $id 의 스토리지 주소가 REMOTE_ADDR 에 없다 (이 파일 위쪽)"
    done
    [[ $DRY -eq 1 ]] || umount_if_stale

    # 1) 사전 점검(읽기 전용): 모든 멤버가 원격 타깃에 보이는지 먼저 확인한다
    for id in $NODES; do
        nqn="$(nqn_of "$id")"; addr="$(addr_of "$id")"
        if at_remote_only "$id"; then
            echo "node$id: 이미 $addr:$PORT 에 붙어 있다"
            continue
        fi
        seen="$(nvme discover -t "$NVT" -a "$addr" -s "$PORT" 2>/dev/null | awk '/^subnqn:/ {print $2}' || true)"
        if ! printf '%s\n' "$seen" | grep -qx "$nqn"; then
            echo "$addr:$PORT 에서 보이는 NQN:" >&2
            printf '%s\n' "$seen" | grep -v '^$' | sed 's/^/  /' >&2 || echo "  <없음 -- discovery listener 확인>" >&2
            die "node$id: $nqn 이 $addr:$PORT($NVT) 에 없다. 아무것도 끊지 않았다."
        fi
        check_ns_unused "$nqn"
        todo+=("$id")
    done
    echo "preflight OK. 다시 붙일 멤버: ${todo[*]:-<없음>}"

    # 2) $MNT 가 바꿀 볼륨이거나 mkfs 할 자기 볼륨이면 먼저 umount
    mid="$(mounted_member)"
    if [[ -n "$mid" ]] && { printf '%s\n' "${todo[@]}" | grep -qx "$mid" || [[ $MKFS -eq 1 && "$mid" == "$me" ]]; }; then
        umount_mnt
    fi

    # 3) 끊고 원격으로 붙인다
    run modprobe "nvme-$NVT"
    for id in "${todo[@]}"; do
        nqn="$(nqn_of "$id")"; addr="$(addr_of "$id")"
        echo "---- node$id: $nqn -> $addr:$PORT ----"
        [[ -z "$(ctrls_of "$nqn")" ]] || run nvme disconnect -n "$nqn"
        run nvme connect -t "$NVT" -a "$addr" -s "$PORT" -n "$nqn" -i "$QUEUES" $SQFLOW_OPT
        [[ $DRY -eq 1 ]] && continue
        for i in $(seq 1 40); do
            dev="$(dev_for_nqn "$nqn" 2>/dev/null || true)"
            [[ -n "$dev" ]] && break
            sleep 0.25
        done
        [[ -n "$dev" ]] || die "node$id: 연결 뒤 $nqn 의 장치를 찾지 못했다"
        echo "node$id: $dev"
    done
    [[ $DRY -eq 0 ]] || { echo "(dry-run) mkfs/마운트는 생략"; return 0; }

    # 4) 자기 볼륨 마운트
    dev="$(dev_for_nqn "$(nqn_of "$me")")"
    fs="$(blkid -p -s TYPE -o value "$dev" 2>/dev/null || true)"
    if [[ $MKFS -eq 1 ]]; then
        findmnt -rno SOURCE | grep -qx "$dev" && die "$dev 가 마운트돼 있어 mkfs 할 수 없다"
        run mkfs.ext4 -F -E lazy_itable_init=0,lazy_journal_init=0,nodiscard "$dev"
    elif [[ "$fs" != ext4 ]]; then
        die "node$me 볼륨 $dev 에 ext4 가 없다 (현재: ${fs:-없음}). 처음이면 --mkfs 를 붙여라."
    fi
    if ! findmnt -no SOURCE "$MNT" >/dev/null 2>&1; then
        run mount "$dev" "$MNT"
    elif [[ "$(findmnt -no SOURCE "$MNT")" != "$dev" ]]; then
        die "$MNT 에 다른 장치($(findmnt -no SOURCE "$MNT"))가 마운트돼 있다"
    fi

    echo
    status
    echo "다음: ./scripts/probe_io_queues.sh (재연결로 큐->CPU 배치가 바뀐다)"
}

down() {
    local id nqn addr ctrl t a remote mid
    [[ $EUID -eq 0 || $DRY -eq 1 ]] || die "root 로 실행하라 (sudo)."
    [[ $DRY -eq 1 ]] || umount_if_stale
    for id in $NODES; do check_ns_unused "$(nqn_of "$id")"; done
    mid="$(mounted_member)"
    if [[ -n "$mid" ]]; then
        umount_mnt
    elif findmnt -no SOURCE "$MNT" >/dev/null 2>&1; then
        echo "$MNT 의 $(findmnt -no SOURCE "$MNT") 는 멤버 볼륨이 아니다 (그대로 둔다)."
    fi
    for id in $NODES; do
        nqn="$(nqn_of "$id")"; remote=0
        while read -r ctrl t a; do
            [[ -n "$ctrl" ]] || continue
            for addr in $(addrs_all_of "$id"); do
                [[ "$a" == "traddr=$addr,trsvcid=$PORT"* ]] && remote=1
            done
        done < <(ctrls_of "$nqn")
        if [[ $remote -eq 1 ]]; then
            run nvme disconnect -n "$nqn"
        else
            echo "node$id: $(addrs_all_of "$id" | sed 's/ / | /'):$PORT 연결 없음"
        fi
    done
    echo
    status
}

[[ $# -ge 1 ]] || usage
CMD="$1"; shift
while [[ $# -gt 0 ]]; do
    case "$1" in
        rdma|tcp-ib|tcp) MODE="$1"; shift ;;
        --mkfs)    MKFS=1; shift ;;
        --dry-run) DRY=1; shift ;;
        *) usage ;;
    esac
done
[[ $MKFS -eq 0 || "$CMD" == up ]] || die "--mkfs 는 up 에만 쓴다"
[[ "$MODE" == rdma ]] || { NVT=tcp; SQFLOW_OPT=--disable-sqflow; }

case "$CMD" in
    status) status ;;
    up)     up ;;
    down)   down ;;
    *)      usage ;;
esac
