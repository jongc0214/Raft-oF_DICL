#ifndef RAFT_TIMINGS_HPP
#define RAFT_TIMINGS_HPP

#include <cstdint>
#include <atomic>
#include <mutex>
#include <vector>
#include <utility>
#include <chrono>

using clock_type = std::chrono::steady_clock;

namespace nvmeof_raft {

/* AeNetSplit: AENet(= AE_RT - R2)을 구간별로 나눈 값. 모두 ns, 각자 자기 호스트 시계로 잰
 * 구간 길이다. 리더 쪽 시각 A~F, 팔로워 쪽 a~d 는 아래 ApplyTimings 의 ae_* 주석 참고.
 *   l_ser   A -> B  리더 메타 proto 변환 + ByteSizeLong (명령 바이트는 안 건드린다)
 *   l_lock  B -> C  call_peer 진입 -> call_mu 획득 (같은 피어로 가는 다른 RPC 대기)
 *   l_enc   C -> D  send_buf 에 메타 직렬화 + 명령 바이트 gather 복사 + post_send
 *                   (2026-11-24 L1/L2 이후. 그 전에는 직렬화가 l_ser, memcpy 가 여기였다)
 *   wire    (E - D) - f_res  전송 양방향 + 양쪽 CQE 감지 대기
 *   l_rx    E -> F  응답 decode_frame + post_recv + ParseFromArray + from_proto
 *   f_rx    a -> b  팔로워 메타 ParseFromArray + from_proto + 명령 바이트를 엔트리별 버퍼로 복사 (와이어로 온다)
 *   f_res   a -> d  팔로워 체류 (RDMA 응답 헤더로 온다). f_tx = f_res - R2 - f_rx */
struct AeNetSplit {
    int64_t l_ser_ns = 0;
    int64_t l_lock_ns = 0;
    int64_t l_enc_ns = 0;
    int64_t wire_ns = 0;
    int64_t l_rx_ns = 0;
    int64_t f_rx_ns = 0;
    int64_t f_res_ns = 0;
    /* [DIAG split] 하위 구간 (진단용). l_conv = to_proto, l_copy = call_mu 뒤 프레임 헤더,
     * l_fill = send_buf 에 메타 직렬화, l_pcopy = payload gather, f_copy = 프레임 해석,
     * f_des = 메타 ParseFromArray, f_pcopy = payload 를 엔트리별 버퍼로 복사 */
    int64_t l_conv_ns = 0;
    int64_t l_copy_ns = 0;
    int64_t l_fill_ns = 0;
    int64_t l_pcopy_ns = 0;
    int64_t f_copy_ns = 0;
    int64_t f_des_ns = 0;
    int64_t f_pcopy_ns = 0;
};

/* ============================================================
 * ProfilingSink -- Raft 로직과 무관한 계측 상태를 한 곳에 모은다.
 *
 * 남은 계측은 apply-timed 분해(아래 ApplyTimings)를 만드는 값뿐이다
 * (2026-11-18 정리: ACI 서브스테이지, Lock A/B/C 대기·보유, CommitWait,
 * 팔로워 핸들러 서브스테이지, 5초 집계 로그, -profile 플래그를 걷어냈다).
 * 그래서 켜고 끄는 스위치가 없다 -- 분해 항은 항상 측정된다.
 *
 * sample_*는 ReplSink가 이번 요청의 샘플을 못 잡았을 때의 폴백이다.
 * append_entries_worker가 data-bearing AE마다 sink 가드 **밖**에서 채운다
 * -- 폴백이 노리는 상황이 바로 하트비트(sink == nullptr)이기 때문이다.
 * ============================================================ */
struct ProfilingSink {
    /* --- AE 배치 통계 (리더 측). raft_client의 -op ae-stats가 읽는다 --- */
    std::atomic<uint64_t> ae_count{0};    /* 데이터가 실린 AE를 보낸 횟수 */
    std::atomic<uint64_t> ae_entries{0};  /* 그 AE들에 실린 엔트리 수의 합 */

    /* --- ReplSink가 샘플을 못 잡았을 때의 폴백 --- */
    std::atomic<int64_t> sample_ae_rt_ns{0};
    std::atomic<int64_t> sample_r2_ns{0};
    std::atomic<int64_t> sample_write_pba_rt_ns{0};
    std::atomic<int64_t> sample_storage_copy_ns{0};
    std::atomic<int64_t> sample_storage_read_ns{0};
    std::atomic<int64_t> sample_storage_write_ns{0};
    std::atomic<int64_t> sample_storage_sync_ns{0};

    std::atomic<bool> sample_leader_side{false};

    /* 마지막으로 commit_index 가 오른 시각 (steady_clock, epoch 기준 ns). apply_timed 의
     * QuorumWait 끝점 (raft_apply.cpp). 서버 전체에 하나뿐이다 -- **c=1 측정 전제**: 진행 중인
     * 요청이 하나라 이 값이 곧 그 요청의 커밋 시각이다. c>1 에서는 다른 묶음의 커밋이 섞인다. */
    std::atomic<int64_t> last_commit_ns{0};
};

/* ============================================================
 * ApplyTimings (raft.go 원본, 필드/주석 그대로 포팅)
 *
 * Identity (rawft):
 *   Total ~= LHandler + LPersist + AENet + FHandler + ReplNet + StorageIO + QuorumWait
 * Identity (goraft baseline):
 *   Total ~= LHandler + LPersist + AENet + FHandler + StorageIO + QuorumWait   (ReplNet = 0)
 *
 * 원본의 Mutex / CommitWait / PostRPC / WgScheduling / ACI 서브스테이지와
 * 보정값은 2026-11-18에 걷어냈다. 남은 것은 항등식 7항 + Total + 진단용
 * SRead/SWrite/SSync 이다.
 * time.Duration(int64 나노초 래퍼) -> int64_t 나노초로 대응.
 * ============================================================ */
struct ApplyTimings {
    /* Total: ApplyTimed 호출 전체의 wall time. 위 항등식의 좌변("Total")에
     * 해당하는데 원본 필드 목록을 옮길 때 빠져 있었다 (proto의
     * ClientApplyTimedResponse에는 total_nanos가 있어서 채울 값이 필요하다). */
    int64_t total_ns = 0;

    /* Leader-local handler vs persist split. */
    int64_t l_handler_ns = 0;   /* apply 진입 -> AE 발사 중 persist 를 뺀 전부:
                                 * 그룹 커밋 큐 대기 + mu 대기 + 인메모리 부기(인코딩 포함)
                                 * + AE 트리거(t_repl) -> 쿼럼 팔로워에게 AE 송신 사이의
                                 *   워커 깨어남·Lock B·AE 조립 (AE 전 복사/push 대기는 뺀다) */
    int64_t l_persist_ns = 0;   /* leader O_DIRECT WriteAtFile + 커밋 뒤로 삐져나온 late Fdatasync
                                 * (+ push 모드는 push 대기) */

    /* AENet = AE_RT - R2, clamp >= 0. Strict L<->F encode+transit+decode. */
    int64_t ae_net_ns = 0;

    /* FHandler = R2 - F_storage_wall, clamp >= 0. Follower handler
     * bookkeeping outside the storage block I/O (lock+checks+log
     * truncate/append+header persist).
     *   rawft: F_storage_wall = WritePBA_RT
     *   goraft: F_storage_wall = follower s.persist(...) wall */
    int64_t f_handler_ns = 0;

    /* ReplNet = WritePBA_RT - StorageIO, clamp >= 0. F<->S RPC
     * codec+transit+decode. Always 0 for goraft (no F->S RPC; follower
     * writes locally inside its own handler). */
    int64_t repl_net_ns = 0;

    /* StorageIO = the actual storage-block I/O wall.
     *   rawft: storage-server pread + pwrite
     *   goraft: follower's s.persist NVMe write+fdatasync wall */
    int64_t storage_io_ns = 0;

    /* StorageIO 를 스토리지 서버가 나눠 보고한 pread / pwrite 합. 진단용이라
     * 항등식에 들어가지 않는다. StorageIO - (둘의 합) = 서버의 배치 처리 중
     * 디스크 밖에서 쓴 시간 (워커가 하나일 때). push 된 배치는 SRead=SWrite=0. */
    int64_t storage_read_ns = 0;
    int64_t storage_write_ns = 0;
    int64_t storage_sync_ns = 0;   /* StorageIO 중 fdatasync. push 된 배치는 팔로워의 장치 flush (= StorageIO) */

    /* AENet 분해 (2026-11-24, 진단용 -- 항등식 밖). 7항의 합이 AENet 이다 (clamp 오차 제외).
     * RDMA·TCP 둘 다 채워진다 (폴백 표본이면 전부 0).
     * D/E/a/d 의 전송별 자리: RDMA 는 post_send 반환 / RECV 완료를 꺼냄, TCP 는 writev 직전 /
     * 요청 body 를 다 읽음 / 응답 헤더를 읽음. 그래서 TCP 의 ae_wire 에는 양쪽 커널 스택(송수신
     * 복사, 프로토콜 처리)이 들어간다 -- 두 전송의 ae_wire 차이가 곧 전송 고유 비용이다.
     *
     *   리더                                       팔로워
     *   A  t_rep (AE_RT 시작)
     *   B  call_peer 진입 (직렬화 끝)
     *   C  call_mu 획득
     *   D  요청 post_send 반환 ───────────────▶  a  요청 RECV 완료를 꺼냄
     *                                             b  handle_append_entries 호출 직전
     *                                             (R2: 핸들러 본체)
     *                                             d  응답 post_send 직전
     *   E  응답 RECV 완료를 꺼냄 ◀─────────────
     *   F  응답 from_proto 끝 (AE_RT 끝)
     *
     * ae_wire 는 전송 양방향과 양쪽의 CQE 감지 대기(스핀이 늦게 본 시간)를 합친 것이다.
     * 둘을 나누려면 NIC completion 타임스탬프가 필요하다 (2단계). */
    int64_t ae_l_ser_ns = 0;    /* A->B  리더 메타 proto 변환 */
    int64_t ae_l_lock_ns = 0;   /* B->C  call_mu 대기 */
    int64_t ae_l_enc_ns = 0;    /* C->D  send_buf 에 직렬화 + 명령 gather + post_send */
    int64_t ae_wire_ns = 0;     /* (E-D) - (d-a)  전송 + CQE 감지 */
    int64_t ae_f_rx_ns = 0;     /* a->b  팔로워 수신 측 decode/parse */
    int64_t ae_f_tx_ns = 0;     /* (d-a) - R2 - f_rx  팔로워 송신 측 (unlock, 직렬화, 프레임) */
    int64_t ae_l_rx_ns = 0;     /* E->F  리더 수신 측 decode/parse */
    int64_t ae_l_conv_ns = 0;   /* [DIAG split] */
    int64_t ae_l_copy_ns = 0;
    int64_t ae_l_fill_ns = 0;
    int64_t ae_l_pcopy_ns = 0;
    int64_t ae_f_copy_ns = 0;
    int64_t ae_f_des_ns = 0;
    int64_t ae_f_pcopy_ns = 0;

    /* QuorumWait = replicate - max(AE 송신까지, AE 전 복사/push 대기) - AE_RT, clamp >= 0.
     * 쿼럼 팔로워의 응답을 받은 뒤 Lock C -> matchIndex 갱신 -> commitIndex 전진 (커밋 부기).
     * 송신 전 구간은 LHandler 로 간다 (2026-11-20). */
    int64_t quorum_wait_ns = 0;
};

/* ============================================================
 * replSample (raft.go 원본)
 * "carries per-RPC measurement walls for one in-flight AE on this
 *  Apply's critical path. AENet/FHandler/ReplNet/Replication are
 *  derived from these on the leader side."
 * ============================================================ */
struct ReplSample {
    // [Diag]
    int peer_index = -1;
    // [Diag]
    int64_t ae_rt_ns = 0;         /* leader rpcCall wall */
    int64_t r2_ns = 0;            /* follower handler wall (HandlerDuration) */
    int64_t write_pba_rt_ns = 0;  /* follower WritePBA wall (= R2 - FHandler) */
    int64_t storage_copy_ns = 0;  /* S internal pread+pwrite (Replication) */
    int64_t storage_read_ns = 0;  /* storage_copy_ns 중 pread 합 (destination 만) */
    int64_t storage_write_ns = 0; /* storage_copy_ns 중 pwrite 합 (destination 만) */
    int64_t storage_sync_ns = 0;  /* storage_copy_ns 중 fdatasync */
    int64_t send_ns = 0;          /* 이 AE 의 송신 시각 (AE_RT 시작, steady_clock epoch ns). 0 = 모름 */
    AeNetSplit ae_split;          /* AENet 분해 (진단용). 전송 시각이 없으면 전부 0 */
    bool leader_side = false;
    /* push 모드에서 팔로워가 pull을 건너뛴 배치 (DECISIONS.md D20). 이때
     * write_pba_rt_ns / storage_copy_ns는 push 대기(Lock A 종료 -> 그 팔로워의
     * push 끝)이고, derive_apply_timings는 Leader-Side와 같은 "AE 전 복사"
     * 분기로 계산한다. */
    bool pushed = false;
};

/* ============================================================
 * replSink (raft.go 원본)
 * "collects per-RPC samples from in-flight appendEntries goroutines for
 *  a single Apply call. Allocated per-Apply by ApplyTimed; non-timed
 *  Apply passes nil and goroutines skip the push."
 * ============================================================ */
class ReplSink {
public:
    explicit ReplSink(size_t n_followers = 2) : n_followers_(n_followers) {}

    void push(const ReplSample &s);

    /* firstSample: "returns the first sample (the quorum-completing
     * follower's timings in a 3-node cluster with self-ACK) and
     * whether one was recorded." */
    std::pair<ReplSample, bool> quorum_sample();

    /* push 대기 측정 (DECISIONS.md D20).
     * set_repl_start: Lock A가 끝나는 시각. apply_internal이 mu를 놓기 전에 남긴다.
     * note_push_end: 팔로워 peer의 push(쓰기 + flush)가 끝난 시각. push job이 남긴다.
     * push_wait_ns: 그 팔로워의 push가 Lock A 뒤로 삐져나온 시간 (0 이상).
     *   기준점이나 끝난 시각이 없으면 0. */
    void set_repl_start(clock_type::time_point t);
    void note_push_end(int peer, clock_type::time_point t);
    int64_t push_wait_ns(int peer);
private:
    std::mutex mu_;
    bool repl_start_set_ = false;
    clock_type::time_point repl_start_{};
    std::vector<std::pair<int, clock_type::time_point>> push_end_;
    std::vector<ReplSample> samples_;
    size_t n_followers_;
    size_t quorum_followers() const { return (n_followers_ + 1) / 2; }
};

/* clamp0: 음수를 0으로. 파생값이 클럭 해상도 때문에 음수가 나올 수 있어
 * 항등식 항들은 전부 이걸 통과한다 (원본 raft.go도 동일). */
inline int64_t timings_clamp0(int64_t v) { return v < 0 ? 0 : v; }

/* ============================================================
 * ApplyTimed가 측정한 wall 시간들. derive_apply_timings의 입력.
 * ============================================================ */
struct ApplyWalls {
    int64_t nvme_ns = 0;         /* persist_circular가 O_DIRECT write+fdatasync에 쓴 시간 */
    int64_t pre_repl_ns = 0;     /* apply 진입 -> AE 발사 직전. 큐/mu 대기 + 부기 + persist */
    int64_t replicate_ns = 0;    /* 리더 -> 쿼럼 전체 wall */
    int64_t sync_tail_ns = 0;    /* late sync: 리더 로그 fdatasync 가 커밋 뒤로 삐져나온 시간 (0 이상) */
    int64_t t_repl_ns = 0;       /* AE 트리거 시각 (steady_clock epoch ns). 송신 전 구간의 기준점 */
};

/* ============================================================
 * derive_apply_timings: 측정한 wall 시간과 ReplSample로부터
 * ApplyTimings의 모든 파생값을 계산한다.
 *
 * 항등식은 raft_timings.h 주석 그대로:
 *   Total ~= LHandler + LPersist + AENet + FHandler + ReplNet
 *            + StorageIO + QuorumWait
 *
 * 원본 raft.go에서는 ApplyTimed 본문에 인라인으로 들어 있었고 이 포팅도
 * 그랬다. apply_internal이 242줄이었던 이유의 일부가 이 40줄이며, 파일
 * I/O도 락도 만지지 않는 순수 산술이라 로직에서 떼어냈다.
 * (total_ns는 호출자가 apply_timed에서 채운다.)
 * ============================================================ */
void derive_apply_timings(const ApplyWalls &w, ReplSink *sink, const ProfilingSink &prof, ApplyTimings &t);

} /* namespace nvmeof_raft */

#endif /* RAFT_TIMINGS_HPP */