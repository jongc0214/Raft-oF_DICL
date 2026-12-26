/* ============================================================
 * raft_rdma_transport.cpp -- rdma_cm + RC QP 위의 요청/응답 RPC.
 *
 * 계약과 설계 근거는 net/include/raft_rdma_transport.h 참고.
 * 이 파일이 아는 것은 "메서드 이름 + 요청 바이트 -> 응답 바이트"까지이고,
 * 그 바이트가 protobuf 라는 것도, 어떤 메서드가 있는지도 모른다.
 *
 * ---- 와이어 프레이밍 ----
 * SEND 한 번이 메시지 하나다 (하드웨어가 경계를 지킨다).
 *   요청:  [u32 method_len][u32 body_len][u64 residence][method][body]
 *   응답:  [u32 err_len   ][u32 body_len][u64 residence][err   ][body]
 * residence 는 RAFT_TIMING=1 빌드에만 있다 (0 이면 헤더는 길이 필드 두 개, 8B). 응답에서만 쓰고
 * 서버가 요청 RECV 완료를 꺼낸 순간부터 응답 post_send 직전까지의 ns 다 (AENet 분해용,
 * 2026-11-24). 요청에서는 0. 헤더 크기가 RAFT_TIMING 에 따라 다르므로 raft_node, raft_client,
 * blockcopy 서버를 같은 설정으로 빌드해야 한다 (섞으면 프레임을 잘못 읽는다).
 * 길이는 빅엔디언 -- 이 프로젝트의 와이어 규약이다 (온-디스크 링은 LE,
 * 혼동하지 말 것: core/include/raft_basics.h 주석 참고).
 * err_len > 0 이면 body 는 비어 있고 클라이언트가 예외를 던진다.
 * ============================================================ */
#include "raft_rdma_transport.h"
#include "raft_basics.h"   /* RAFT_TIMING 기본값 */

#include <infiniband/verbs.h>
#include <rdma/rdma_cma.h>

#include <arpa/inet.h>
#include <netdb.h>
#include <poll.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <fcntl.h>
#include <chrono>
#include <cstring>
#include <iostream>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

namespace nvmeof_raft {

namespace {

/* 프레임 헤더: 길이 필드 두 개 (+ RAFT_TIMING=1 이면 residence u64) */
#if RAFT_TIMING
constexpr size_t kHdrBytes = 16;
constexpr size_t kResidenceOff = 8;
#else
constexpr size_t kHdrBytes = 8;
#endif

/* AENet 분해용 시각 (raft_rdma_transport.h 의 RpcCallStamps 주석).
 * RAFT_TIMING=0 이면 시각을 찍지 않고 헤더에 residence 자리도 없다: 아래 둘은 0 으로 남는다. */
thread_local RpcCallStamps t_call_stamps;
thread_local int64_t t_serve_recv_ns = 0;
thread_local int64_t t_serve_decoded_ns = 0;   /* [DIAG split] */

#if RAFT_TIMING
int64_t stamp_now_ns() {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
               std::chrono::steady_clock::now().time_since_epoch()).count();
}
#endif

/* 완료를 기다리는 한 번의 poll 간격. stop_flag 확인 주기이기도 하다. */
constexpr int kPollSliceMs = 200;

/* 클라이언트 RPC 의 기본 상한. 무한 대기하면 리더가 죽은 팔로워에
 * 영구히 매달린다 (TCP 쪽 SO_RCVTIMEO 와 같은 역할). */
constexpr int kCallTimeoutMs = 5000;

/* 완료 대기의 스핀 예산 (µs). 블로킹 poll() 로 내려가기 전에 ibv_poll_cq 를
 * 도는 시간이다.
 *
 * ---- 왜 ----
 * poll() 로 잠들면 그 코어가 유휴 상태로 내려가고, 유휴창이 C6 의 target
 * residency(이 클러스터에서 600µs)를 넘으면 커널이 C6 를 고른다. 그러면 다음
 * 완료가 exit latency(133µs)를 문다. AENet 이 페이로드에 따라 4.14배 커지던
 * 원인이 정확히 이것이었다 -- 메시지는 엔트리당 16B 로 고정인데, 페이로드가
 * 커지며 명령 간격이 길어져 C6 에 들어갈 확률이 1.7% -> 98.7% 로 바뀌었다.
 * C6 만 비활성화하면 AENet 이 4.14배 -> 1.19배로 평평해지는 것을 실측했다.
 *
 * ---- 왜 서버는 무한이고 클라이언트는 유계인가 ----
 * serve_rdma_connection 은 원래도 timeout_ms = -1 로 부르므로 무한 스핀이
 * 타임아웃 의미를 바꾸지 않는다. 그리고 C6 임계를 넘는 긴 유휴창(명령 간격
 * 800~2400µs)이 바로 거기다. 대신 살아있는 커넥션당 코어 하나를 상시 쓴다.
 *
 * rdma_invoke 는 유계여야 한다. 무한으로 두면 kCallTimeoutMs 가 무력화되는데,
 * **에러 완료가 영영 안 오는 경로가 실재한다** -- rdma_connect 의
 * rnr_retry_count = 7 은 IB 규약상 무한 재시도라서, 피어가 살아있으나 recv 를
 * 안 깔아둔 상태면 RNR NAK 가 영원히 반복된다. 그러면 append_entries_worker 가
 * 그 피어의 call_mu 를 영구히 쥐고, 하트비트마다 새 워커가 줄을 서며
 * (reap_finished_threads 는 done 이 선 것만 회수한다) 결국 pthread_create 실패 ->
 * std::terminate 로 리더가 죽는다. 2000µs 는 실측 AE_RT 최대(128KiB 에서
 * 958µs)의 두 배이므로 정상 동작에서는 절대 블로킹으로 내려가지 않는다. */
/* TCP 전송(net/src/raft_wire_codec.cpp 의 kTcpSpinServeUs / kTcpSpinClientUs)도 같은 값을
 * 쓴다 (11-13: RDMA·TCP 둘 다 폴링). 여기를 바꾸면 그쪽도 바꿀 것. */
constexpr int kSpinServeUs  = -1;     /* serve_rdma_connection: 무한 */
// constexpr int kSpinServeUs  = 0;     /* serve_rdma_connection: sleep */
constexpr int kSpinClientUs = 2000;   /* rdma_invoke: 유계 (raft_node 의 AE / blockcopy 호출) */

/* rdma_invoke 의 스핀 예산, 프로세스 단위. 기본은 kSpinClientUs 이고 raft_client 만
 * rdma_set_client_spin_us(0) 으로 끈다 (2026-11-19: 클라이언트 C 개가 코어를 하나씩
 * 잡아 C > 코어 수에서 처리량이 무너졌다). 0 이면 ibv_poll_cq 한 번 뒤 comp channel
 * poll() 로 잠들고 완료 이벤트에 깨어난다. */
std::atomic<int> g_spin_client_us{kSpinClientUs};

constexpr int kCqDepth = 8;
constexpr int kMaxWr = 4;

void put_be32(uint8_t *p, uint32_t v) {
    p[0] = static_cast<uint8_t>((v >> 24) & 0xFF);
    p[1] = static_cast<uint8_t>((v >> 16) & 0xFF);
    p[2] = static_cast<uint8_t>((v >> 8) & 0xFF);
    p[3] = static_cast<uint8_t>(v & 0xFF);
}

uint32_t get_be32(const uint8_t *p) {
    return (static_cast<uint32_t>(p[0]) << 24) | (static_cast<uint32_t>(p[1]) << 16) |
           (static_cast<uint32_t>(p[2]) << 8) | static_cast<uint32_t>(p[3]);
}

#if RAFT_TIMING
void put_be64(uint8_t *p, uint64_t v) {
    put_be32(p, static_cast<uint32_t>(v >> 32));
    put_be32(p + 4, static_cast<uint32_t>(v));
}

uint64_t get_be64(const uint8_t *p) {
    return (static_cast<uint64_t>(get_be32(p)) << 32) | get_be32(p + 4);
}
#endif

[[noreturn]] void fail(const std::string &what) {
    throw std::runtime_error("rdma: " + what + ": " + std::strerror(errno));
}

/* ============================================================
 * RdmaConn -- 커넥션 하나의 verbs 자원 일체.
 * 클라이언트와 서버가 같은 구조를 쓴다 (한쪽은 connect, 한쪽은 accept).
 * ============================================================ */
struct RdmaConn {
    rdma_cm_id *id = nullptr;
    ibv_pd *pd = nullptr;
    ibv_cq *cq = nullptr;
    ibv_comp_channel *chan = nullptr;
    ibv_mr *send_mr = nullptr;
    ibv_mr *recv_mr = nullptr;
    uint8_t *send_buf = nullptr;
    uint8_t *recv_buf = nullptr;

    /* 커넥션당 동시 1건 (헤더의 직렬화 규약) */
    std::mutex call_mu;

    /* 폴링 서버의 응답 직렬화. 응답은 apply 워커 등 아무 스레드에서나 온다 */
    std::mutex reply_mu;

    /* 서버 쪽 커넥션 스레드 종료 신호 */
    std::atomic<bool> stop{false};

    ~RdmaConn() { teardown(); }

    void teardown() {
        if (id != nullptr && id->qp != nullptr) {
            rdma_destroy_qp(id);
        }
        if (send_mr != nullptr) { ibv_dereg_mr(send_mr); send_mr = nullptr; }
        if (recv_mr != nullptr) { ibv_dereg_mr(recv_mr); recv_mr = nullptr; }
        delete[] send_buf; send_buf = nullptr;
        delete[] recv_buf; recv_buf = nullptr;
        if (cq != nullptr) { ibv_destroy_cq(cq); cq = nullptr; }
        if (chan != nullptr) { ibv_destroy_comp_channel(chan); chan = nullptr; }
        if (pd != nullptr) { ibv_dealloc_pd(pd); pd = nullptr; }
        if (id != nullptr) { rdma_destroy_id(id); id = nullptr; }
    }
};

/* PD / CQ / QP / MR 를 만들고 recv 버퍼를 등록한다. id 는 이미
 * (클라이언트) route 해석이 끝났거나 (서버) CONNECT_REQUEST 로 받은 것. */
void setup_conn(RdmaConn *c, rdma_cm_id *id) {
    c->id = id;

    c->pd = ibv_alloc_pd(id->verbs);
    if (c->pd == nullptr) { fail("ibv_alloc_pd"); }

    c->chan = ibv_create_comp_channel(id->verbs);
    if (c->chan == nullptr) { fail("ibv_create_comp_channel"); }

    c->cq = ibv_create_cq(id->verbs, kCqDepth, nullptr, c->chan, 0);
    if (c->cq == nullptr) { fail("ibv_create_cq"); }
    if (ibv_req_notify_cq(c->cq, 0) != 0) { fail("ibv_req_notify_cq"); }

    ibv_qp_init_attr qa{};
    qa.send_cq = c->cq;
    qa.recv_cq = c->cq;
    qa.qp_type = IBV_QPT_RC;
    qa.cap.max_send_wr = kMaxWr;
    qa.cap.max_recv_wr = kMaxWr;
    qa.cap.max_send_sge = 1;
    qa.cap.max_recv_sge = 1;
    if (rdma_create_qp(id, c->pd, &qa) != 0) { fail("rdma_create_qp"); }

    c->send_buf = new uint8_t[kRdmaMaxMessageBytes];
    c->recv_buf = new uint8_t[kRdmaMaxMessageBytes];
    c->send_mr = ibv_reg_mr(c->pd, c->send_buf, kRdmaMaxMessageBytes, IBV_ACCESS_LOCAL_WRITE);
    if (c->send_mr == nullptr) { fail("ibv_reg_mr(send)"); }
    c->recv_mr = ibv_reg_mr(c->pd, c->recv_buf, kRdmaMaxMessageBytes, IBV_ACCESS_LOCAL_WRITE);
    if (c->recv_mr == nullptr) { fail("ibv_reg_mr(recv)"); }
}

void post_recv(RdmaConn *c) {
    ibv_sge sge{};
    sge.addr = reinterpret_cast<uint64_t>(c->recv_buf);
    sge.length = static_cast<uint32_t>(kRdmaMaxMessageBytes);
    sge.lkey = c->recv_mr->lkey;

    ibv_recv_wr wr{};
    wr.wr_id = 1;   /* RECV */
    wr.sg_list = &sge;
    wr.num_sge = 1;

    ibv_recv_wr *bad = nullptr;
    if (ibv_post_recv(c->id->qp, &wr, &bad) != 0) { fail("ibv_post_recv"); }
}

void post_send(RdmaConn *c, size_t len) {
    ibv_sge sge{};
    sge.addr = reinterpret_cast<uint64_t>(c->send_buf);
    sge.length = static_cast<uint32_t>(len);
    sge.lkey = c->send_mr->lkey;

    ibv_send_wr wr{};
    wr.wr_id = 2;   /* SEND */
    wr.opcode = IBV_WR_SEND;
    wr.send_flags = IBV_SEND_SIGNALED;
    wr.sg_list = &sge;
    wr.num_sge = 1;

    ibv_send_wr *bad = nullptr;
    if (ibv_post_send(c->id->qp, &wr, &bad) != 0) { fail("ibv_post_send"); }
}

/* 완료 하나를 기다린다.
 * 반환 true = wc 채움, false = timeout_ms 안에 아무것도 안 옴 / stop 신호.
 * 완료 상태가 IBV_WC_SUCCESS 가 아니면 예외 (커넥션이 끊긴 경우 포함).
 *
 * spin_us: 블로킹 poll() 로 내려가기 전에 ibv_poll_cq 를 도는 예산 (kSpinServeUs /
 * kSpinClientUs 주석 참고).  0 = 스핀 없음(예전 동작),  >0 = 유계,  <0 = 무한.
 *
 * **스핀 루프 안에서도 stop 과 timeout_ms 를 확인한다.** 이게 빠지면 무한 스핀에서
 *   - 서버: run_rdma_listener 의 c->stop 이 무시되어 join() 이 영구 블록한다
 *           (커넥션 종료 경로와 리스너 셧다운 경로 둘 다). SIGTERM 으로 못 죽는다.
 *   - 클라이언트: kCallTimeoutMs 가 무력화되어 응답 없는 피어에 영구히 매달린다.
 * 둘 다 조용히 깨지는 종류라 여기 명시해 둔다.
 *
 * 경과 시간은 실제 시계로 잰다. 예전에는 poll() 이 일찍 돌아와도 슬라이스 전체를
 * 더했는데(waited += slice), 그러면 스핀 시간이 회계에서 빠지고 타임아웃이
 * 실제보다 길어진다. */
bool wait_completion(RdmaConn *c, ibv_wc *wc, int timeout_ms,
                     std::atomic<bool> *stop, int spin_us) {
    using spin_clock = std::chrono::steady_clock;
    const auto t_start = spin_clock::now();

    auto elapsed_ms = [&t_start]() -> int {
        return static_cast<int>(std::chrono::duration_cast<std::chrono::milliseconds>(
                                    spin_clock::now() - t_start).count());
    };

    /* 완료 하나를 꺼낸다. 없으면 false, 에러 상태면 예외. */
    auto take_completion = [&]() -> bool {
        int n = ibv_poll_cq(c->cq, 1, wc);
        if (n < 0) { fail("ibv_poll_cq"); }
        if (n == 0) { return false; }
        if (wc->status != IBV_WC_SUCCESS) {
            throw std::runtime_error(std::string("rdma: completion failed: ") +
                                      ibv_wc_status_str(wc->status));
        }
        return true;
    };

    for (;;) {
        /* ---- 1) 스핀 ----
         * spin_us == 0 이면 spin_end 가 지금이라 ibv_poll_cq 를 한 번만 돌고
         * 빠져나간다 = 예전 동작 그대로. spin_us < 0 이면 아래 break 조건이
         * 절대 참이 되지 않아 take/stop/timeout 으로만 나간다. */
        const auto spin_end =
            spin_clock::now() + std::chrono::microseconds(spin_us > 0 ? spin_us : 0);
        for (;;) {
            if (take_completion()) { return true; }
            if (stop != nullptr && stop->load()) { return false; }
            if (timeout_ms >= 0 && elapsed_ms() >= timeout_ms) { return false; }
            if (spin_us >= 0 && spin_clock::now() >= spin_end) { break; }
            __builtin_ia32_pause();   /* SMT 형제 스레드에 발행 슬롯을 양보 */
        }

        /* ---- 2) 블로킹 폴백 ---- */
        int slice = kPollSliceMs;
        if (timeout_ms >= 0) {
            int left = timeout_ms - elapsed_ms();
            if (left <= 0) { return false; }
            if (left < slice) { slice = left; }
        }

        pollfd pfd{};
        pfd.fd = c->chan->fd;
        pfd.events = POLLIN;
        int pr = ::poll(&pfd, 1, slice);
        if (pr < 0) {
            if (errno == EINTR) { continue; }
            fail("poll(comp_channel)");
        }
        if (pr == 0) { continue; }   /* 타임슬라이스 만료 -- 위에서 stop/timeout 재확인 */

        ibv_cq *ev_cq = nullptr;
        void *ev_ctx = nullptr;
        if (ibv_get_cq_event(c->chan, &ev_cq, &ev_ctx) != 0) { fail("ibv_get_cq_event"); }
        ibv_ack_cq_events(ev_cq, 1);
        if (ibv_req_notify_cq(c->cq, 0) != 0) { fail("ibv_req_notify_cq"); }
    }
}

/* 프레임 헤더와 head 만 send_buf 에 쓴다. 반환: body 를 쓸 위치(send_buf 기준 오프셋).
 * body 는 호출자가 그 자리에 body_len 바이트를 쓴다 -- encode_frame 처럼 복사하거나,
 * rdma_invoke_fill 처럼 직렬화를 send_buf 위에서 직접 하거나. 총 길이 = 반환값 + body_len. */
size_t encode_frame_head(RdmaConn *c, const std::string &head, size_t body_len) {
    size_t total = kHdrBytes + head.size() + body_len;
    if (total > kRdmaMaxMessageBytes) {
        throw std::runtime_error("rdma: message too large (" + std::to_string(total) +
                                  " > " + std::to_string(kRdmaMaxMessageBytes) + ")");
    }
    put_be32(c->send_buf, static_cast<uint32_t>(head.size()));
    put_be32(c->send_buf + 4, static_cast<uint32_t>(body_len));
#if RAFT_TIMING
    put_be64(c->send_buf + kResidenceOff, 0);
#endif
    std::memcpy(c->send_buf + kHdrBytes, head.data(), head.size());
    return kHdrBytes + head.size();
}

/* 요청/응답 프레임을 send_buf 에 채운다. 반환: 총 길이 */
size_t encode_frame(RdmaConn *c, const std::string &head, const std::vector<uint8_t> &body) {
    const size_t off = encode_frame_head(c, head, body.size());
    if (!body.empty()) {
        std::memcpy(c->send_buf + off, body.data(), body.size());
    }
    return off + body.size();
}

/* 서버: 응답 post_send 직전에 체류 시간을 헤더에 덮어쓴다. recv_ns == 0 (모름) 이면 0 그대로 */
void stamp_residence(RdmaConn *c, int64_t recv_ns) {
#if RAFT_TIMING
    if (recv_ns != 0) {
        put_be64(c->send_buf + kResidenceOff, static_cast<uint64_t>(stamp_now_ns() - recv_ns));
    }
#else
    (void)c;
    (void)recv_ns;
#endif
}

/* recv_buf 의 프레임을 분해한다. 길이가 버퍼를 넘으면 예외. */
void decode_frame(const RdmaConn *c, uint32_t received,
                  std::string &head, std::vector<uint8_t> &body) {
    if (received < kHdrBytes) {
        throw std::runtime_error("rdma: short frame");
    }
    uint32_t head_len = get_be32(c->recv_buf);
    uint32_t body_len = get_be32(c->recv_buf + 4);
    if (static_cast<size_t>(head_len) + body_len + kHdrBytes > received) {
        throw std::runtime_error("rdma: truncated frame");
    }
    head.assign(reinterpret_cast<const char *>(c->recv_buf + kHdrBytes), head_len);
    body.assign(c->recv_buf + kHdrBytes + head_len,
                c->recv_buf + kHdrBytes + head_len + body_len);
}

/* decode_frame 과 같지만 body 를 복사하지 않고 recv_buf 안을 가리킨다 (2026-11-24, L1).
 * 다음 post_recv 전까지만 유효하다 -- serve_rdma_connection 은 디스패치가 끝난 뒤에
 * post_recv 하므로 디스패치 동안은 안전하다. */
void decode_frame_view(const RdmaConn *c, uint32_t received,
                       std::string &head, const uint8_t **body, size_t *body_size) {
    if (received < kHdrBytes) {
        throw std::runtime_error("rdma: short frame");
    }
    uint32_t head_len = get_be32(c->recv_buf);
    uint32_t body_len = get_be32(c->recv_buf + 4);
    if (static_cast<size_t>(head_len) + body_len + kHdrBytes > received) {
        throw std::runtime_error("rdma: truncated frame");
    }
    head.assign(reinterpret_cast<const char *>(c->recv_buf + kHdrBytes), head_len);
    *body = c->recv_buf + kHdrBytes + head_len;
    *body_size = body_len;
}

/* "host:port" -> addrinfo. rdma_resolve_addr 에 넘길 sockaddr 을 얻는다. */
void split_addr(const std::string &address, std::string &host, std::string &port) {
    size_t colon = address.rfind(':');
    if (colon == std::string::npos) {
        throw std::runtime_error("rdma: address must be host:port -- got '" + address + "'");
    }
    host = address.substr(0, colon);
    port = address.substr(colon + 1);
}

} /* anonymous namespace */

/* ============================================================
 * 클라이언트
 * ============================================================ */

struct RdmaClientHandle {
    rdma_event_channel *ec = nullptr;
    RdmaConn conn;

    ~RdmaClientHandle() {
        if (conn.id != nullptr) {
            rdma_disconnect(conn.id);
        }
        conn.teardown();
        if (ec != nullptr) { rdma_destroy_event_channel(ec); ec = nullptr; }
    }
};

namespace {

/* cm 이벤트 하나를 기다린다. 기대한 타입이 아니면 예외.
 * peer 는 에러 메시지에만 쓴다 ("어느 주소로 가다 실패했나"). */
void expect_cm_event(rdma_event_channel *ec, rdma_cm_event_type want, int timeout_ms,
                     const std::string &peer) {
    pollfd pfd{};
    pfd.fd = ec->fd;
    pfd.events = POLLIN;
    int pr = ::poll(&pfd, 1, timeout_ms);
    if (pr < 0) { fail("poll(cm event channel)"); }
    if (pr == 0) {
        throw std::runtime_error(std::string("rdma: ") + peer +
                                  ": timed out waiting for " + rdma_event_str(want));
    }

    rdma_cm_event *ev = nullptr;
    if (rdma_get_cm_event(ec, &ev) != 0) { fail("rdma_get_cm_event"); }
    rdma_cm_event_type got = ev->event;
    int status = ev->status;
    rdma_ack_cm_event(ev);

    if (got != want) {
        std::string msg = std::string("rdma: ") + peer + ": " + rdma_event_str(got);
        if (status < 0) {
            msg += " (" + std::string(std::strerror(-status)) + ")";
        }
        /* 자주 나오는 둘은 원인을 같이 적는다. rdma_cm 은 목적지 IP 로 가는
         * 경로를 **IPoIB 넷디바이스에서** 찾는다. 그래서 IB 링크가 DOWN 이거나
         * 그 인터페이스에 IPv4 주소가 없으면 라우트가 이더넷으로 빠지고
         * ENODEV 가 된다 -- "주소가 틀렸다" 가 아니다. */
        if (got == RDMA_CM_EVENT_ADDR_ERROR) {
            msg += " -- 이 호스트에서 그 IP 로 가는 RDMA 경로가 없다. "
                   "`ip route get <ip>` 가 ib 인터페이스로 나가는지, "
                   "`ip -4 addr show` 에 IPoIB 주소가 있는지, "
                   "링크가 ACTIVE 인지 확인할 것 (아니면 -transport tcp)";
        } else if (got == RDMA_CM_EVENT_ROUTE_ERROR) {
            msg += " -- IPoIB 주소는 있으나 경로 해석이 실패했다 "
                   "(서브넷 매니저 / 상대 링크 상태 확인)";
        } else if (got == RDMA_CM_EVENT_REJECTED ||
                   got == RDMA_CM_EVENT_CONNECT_ERROR) {
            msg += " -- 상대가 그 포트에 RDMA 로 리슨하고 있지 않을 수 있다 "
                   "(원격에서 `rdma resource show cm_id | grep :<port>`)";
        }
        throw std::runtime_error(msg);
    }
}

} /* anonymous namespace */

RdmaClientHandle *rdma_dial(const std::string &address, int timeout_ms) {
    std::string host, port;
    split_addr(address, host, port);

    addrinfo hints{};
    hints.ai_family = AF_INET;
    hints.ai_socktype = SOCK_STREAM;
    addrinfo *ai = nullptr;
    int rc = ::getaddrinfo(host.c_str(), port.c_str(), &hints, &ai);
    if (rc != 0) {
        throw std::runtime_error("rdma: getaddrinfo(" + address + "): " + gai_strerror(rc));
    }
    std::unique_ptr<addrinfo, decltype(&::freeaddrinfo)> ai_guard(ai, &::freeaddrinfo);

    auto h = std::unique_ptr<RdmaClientHandle>(new RdmaClientHandle());

    h->ec = rdma_create_event_channel();
    if (h->ec == nullptr) { fail("rdma_create_event_channel"); }

    rdma_cm_id *id = nullptr;
    if (rdma_create_id(h->ec, &id, nullptr, RDMA_PS_TCP) != 0) { fail("rdma_create_id"); }
    h->conn.id = id;   /* 실패 경로에서도 소멸자가 정리하도록 먼저 넣어 둔다 */

    if (rdma_resolve_addr(id, nullptr, ai->ai_addr, timeout_ms) != 0) {
        fail("rdma_resolve_addr(" + address + ")");
    }
    expect_cm_event(h->ec, RDMA_CM_EVENT_ADDR_RESOLVED, timeout_ms, address);

    if (rdma_resolve_route(id, timeout_ms) != 0) { fail("rdma_resolve_route"); }
    expect_cm_event(h->ec, RDMA_CM_EVENT_ROUTE_RESOLVED, timeout_ms, address);

    setup_conn(&h->conn, id);
    post_recv(&h->conn);   /* 응답을 받을 자리를 먼저 깔아 둔다 */

    rdma_conn_param cp{};
    cp.initiator_depth = 1;
    cp.responder_resources = 1;
    cp.retry_count = 7;
    cp.rnr_retry_count = 7;
    if (rdma_connect(id, &cp) != 0) { fail("rdma_connect(" + address + ")"); }
    expect_cm_event(h->ec, RDMA_CM_EVENT_ESTABLISHED, timeout_ms, address);

    return h.release();
}

void rdma_close(RdmaClientHandle *h) { delete h; }

void rdma_set_client_spin_us(int us) {
    g_spin_client_us.store(us < 0 ? 0 : us, std::memory_order_relaxed);   /* 무한은 막는다 (kCallTimeoutMs 무력화) */
}

std::vector<uint8_t> rdma_invoke(RdmaClientHandle *h, const std::string &method,
                                  const std::vector<uint8_t> &req_body,
                                  const char *err_prefix) {
    return rdma_invoke_fill(
        h, method, req_body.size(),
        [&req_body](uint8_t *dst) {
            if (!req_body.empty()) {
                std::memcpy(dst, req_body.data(), req_body.size());
            }
        },
        err_prefix);
}

std::vector<uint8_t> rdma_invoke_fill(RdmaClientHandle *h, const std::string &method,
                                       size_t body_len,
                                       const std::function<void(uint8_t *dst)> &fill,
                                       const char *err_prefix) {
    if (h == nullptr) {
        throw std::runtime_error("rdma_invoke: null handle");
    }
    std::lock_guard<std::mutex> lk(h->conn.call_mu);
#if RAFT_TIMING
    RpcCallStamps st;
    st.locked_ns = stamp_now_ns();
#endif

    const size_t body_off = encode_frame_head(&h->conn, method, body_len);
#if RAFT_TIMING
    st.framed_ns = stamp_now_ns();   /* [DIAG split] */
#endif
    fill(h->conn.send_buf + body_off);
#if RAFT_TIMING
    st.filled_ns = stamp_now_ns();   /* [DIAG split] */
#endif
    post_send(&h->conn, body_off + body_len);
#if RAFT_TIMING
    st.posted_ns = stamp_now_ns();
#endif

    /* SEND 완료와 RECV 완료를 각각 기다린다. 순서는 보장되지 않으므로
     * opcode 로 분류한다 (커넥션당 1건이라 둘뿐이다). */
    bool got_send = false, got_recv = false;
    uint32_t received = 0;
    while (!got_send || !got_recv) {
        ibv_wc wc{};
        if (!wait_completion(&h->conn, &wc, kCallTimeoutMs, nullptr,
                             g_spin_client_us.load(std::memory_order_relaxed))) {
            throw std::runtime_error("rdma_invoke: timed out on " + method);
        }
        if (wc.opcode == IBV_WC_RECV) {
            got_recv = true;
            received = wc.byte_len;
#if RAFT_TIMING
            st.recv_ns = stamp_now_ns();
#endif
        } else {
            got_send = true;
        }
    }

    std::string err;
    std::vector<uint8_t> body;
    decode_frame(&h->conn, received, err, body);
#if RAFT_TIMING
    st.peer_residence_ns = static_cast<int64_t>(get_be64(h->conn.recv_buf + kResidenceOff));
    t_call_stamps = st;
#endif

    /* 다음 호출을 위한 recv 를 즉시 다시 깔아 둔다 */
    post_recv(&h->conn);

    if (!err.empty()) {
        throw std::runtime_error(std::string(err_prefix) + err);
    }
    return body;
}

/* ============================================================
 * 서버
 * ============================================================ */

namespace {

/* 커넥션 하나를 끝까지 처리한다 (커넥션당 스레드 하나).
 * TCP 쪽 serve_rpc_connection 과 같은 골격이다. */
void serve_rdma_connection(RdmaConn *c, const char *tag,
                            const RpcMethodDispatcher &dispatch) {
    try {
        for (;;) {
            ibv_wc wc{};
            if (!wait_completion(c, &wc, -1, &c->stop, kSpinServeUs)) {
                return;   /* stop 신호 */
            }
            if (wc.opcode != IBV_WC_RECV) {
                continue;   /* 직전 응답의 SEND 완료 */
            }
#if RAFT_TIMING
            t_serve_recv_ns = stamp_now_ns();
#endif

            /* body 는 recv_buf 를 가리킨다 (복사 없음). 아래 post_recv 전까지 유효하다 */
            std::string method;
            const uint8_t *body = nullptr;
            size_t body_size = 0;
            decode_frame_view(c, wc.byte_len, method, &body, &body_size);
#if RAFT_TIMING
            t_serve_decoded_ns = stamp_now_ns();   /* [DIAG split] */
#endif

            std::string err;
            std::vector<uint8_t> rsp_body;
            try {
                if (!dispatch(method, RpcBody(body, body_size), rsp_body)) {
                    err = "unregistered method: " + method;
                }
            } catch (const std::exception &e) {
                err = e.what();
            }

            /* 응답을 보내기 **전에** 다음 요청 자리를 깔아 둔다 --
             * 클라이언트는 응답을 받는 즉시 다음 요청을 보낼 수 있다. */
            post_recv(c);

            size_t len = encode_frame(c, err, err.empty() ? rsp_body : std::vector<uint8_t>{});
            stamp_residence(c, t_serve_recv_ns);
            post_send(c, len);

            if (!err.empty()) {
                std::cerr << "[rpc-error] " << tag << " " << method << ": " << err << "\n";
            }
        }
    } catch (const std::exception &e) {
        if (!c->stop.load()) {
            std::cerr << "[rpc-error] " << tag << " connection closed: " << e.what() << "\n";
        }
    }
}

} /* anonymous namespace */

void run_rdma_listener(const std::string &bind_host, int port, const char *tag,
                        const RpcMethodDispatcher &dispatch,
                        std::atomic<bool> *stop_flag) {
    rdma_event_channel *ec = rdma_create_event_channel();
    if (ec == nullptr) { fail("rdma_create_event_channel"); }

    rdma_cm_id *listener = nullptr;
    if (rdma_create_id(ec, &listener, nullptr, RDMA_PS_TCP) != 0) { fail("rdma_create_id"); }

    sockaddr_in sin{};
    sin.sin_family = AF_INET;
    sin.sin_port = htons(static_cast<uint16_t>(port));
    sin.sin_addr.s_addr = INADDR_ANY;
    if (!bind_host.empty() && bind_host != "0.0.0.0") {
        if (::inet_pton(AF_INET, bind_host.c_str(), &sin.sin_addr) != 1) {
            throw std::runtime_error("rdma: bind address '" + bind_host +
                                      "' is not an IPv4 address (RDMA needs the "
                                      "IPoIB address, not a hostname)");
        }
    }
    if (rdma_bind_addr(listener, reinterpret_cast<sockaddr *>(&sin)) != 0) {
        int e = errno;
        std::string where = (bind_host.empty() ? std::string("0.0.0.0") : bind_host) +
                            ":" + std::to_string(port);
        /* RDMA CM 은 **커널 TCP 포트 테이블과 별개의 포트 공간**을 쓴다.
         * 그래서 (1) 같은 포트를 이미 쓰는 RDMA 리스너가 있어도 `ss` 에는
         * 안 보이고, (2) librdmacm 은 그 충돌을 EADDRINUSE 가 아니라
         * EADDRNOTAVAIL 로 보고한다. 실제로 이 메시지 때문에 "주소가 없다"로
         * 오해하기 쉬워서 확인 방법을 같이 적는다. */
        throw std::runtime_error(
            "rdma: rdma_bind_addr(" + where + "): " + std::strerror(e) +
            " -- RDMA 포트 공간은 ss 에 안 보인다. 같은 포트를 쓰는 리스너가"
            " 있는지 `rdma resource show cm_id | grep :" + std::to_string(port) +
            "` 로 확인할 것");
    }
    if (rdma_listen(listener, 16) != 0) { fail("rdma_listen"); }

    std::vector<std::unique_ptr<RdmaConn>> conns;
    std::vector<std::thread> threads;

    for (;;) {
        if (stop_flag != nullptr && stop_flag->load()) { break; }

        pollfd pfd{};
        pfd.fd = ec->fd;
        pfd.events = POLLIN;
        int pr = ::poll(&pfd, 1, kPollSliceMs);
        if (pr < 0) {
            if (errno == EINTR) { continue; }
            break;
        }
        if (pr == 0) { continue; }

        rdma_cm_event *ev = nullptr;
        if (rdma_get_cm_event(ec, &ev) != 0) { break; }

        rdma_cm_event_type type = ev->event;
        rdma_cm_id *cid = ev->id;
        rdma_ack_cm_event(ev);

        if (type == RDMA_CM_EVENT_CONNECT_REQUEST) {
            auto c = std::unique_ptr<RdmaConn>(new RdmaConn());
            try {
                setup_conn(c.get(), cid);
                post_recv(c.get());
                rdma_conn_param cp{};
                cp.initiator_depth = 1;
                cp.responder_resources = 1;
                cp.rnr_retry_count = 7;
                if (rdma_accept(cid, &cp) != 0) { fail("rdma_accept"); }
            } catch (const std::exception &e) {
                std::cerr << "[rpc-error] " << tag << " accept failed: " << e.what() << "\n";
                rdma_reject(cid, nullptr, 0);
                c->id = nullptr;   /* cid 소유권을 넘기지 않는다 */
                continue;
            }
            cid->context = c.get();
            conns.push_back(std::move(c));
        } else if (type == RDMA_CM_EVENT_ESTABLISHED) {
            auto *c = static_cast<RdmaConn *>(cid->context);
            if (c != nullptr) {
                threads.emplace_back([c, tag, &dispatch]() {
                    serve_rdma_connection(c, tag, dispatch);
                });
            }
        } else if (type == RDMA_CM_EVENT_DISCONNECTED) {
            auto *c = static_cast<RdmaConn *>(cid->context);
            if (c != nullptr) { c->stop.store(true); }
        }
    }

    for (auto &c : conns) { c->stop.store(true); }
    for (auto &t : threads) { if (t.joinable()) { t.join(); } }
    conns.clear();

    rdma_destroy_id(listener);
    rdma_destroy_event_channel(ec);
}

namespace {

/* 폴링 서버의 응답. 요청을 받은 연결에 다음 요청 자리를 깔고(post_recv) 응답을 보낸다 --
 * serve_rdma_connection 과 같은 순서다. 연결당 진행 중 요청은 하나라 send_buf 를 같이 쓰지
 * 않지만, 폴러와 다른 스레드가 같은 QP 에 post 하므로 reply_mu 로 묶는다. */
RpcReply make_polled_reply(const std::shared_ptr<RdmaConn> &c, const char *tag,
                           const std::string &method, int64_t recv_ns) {
    return [c, tag, method, recv_ns](const std::string &err, const std::vector<uint8_t> &rsp_body) {
        std::lock_guard<std::mutex> g(c->reply_mu);
        if (c->stop.load()) {
            return;   /* 끊긴 연결: 버린다 */
        }
        try {
            post_recv(c.get());
            size_t len = encode_frame(c.get(), err, err.empty() ? rsp_body : std::vector<uint8_t>{});
            stamp_residence(c.get(), recv_ns);
            post_send(c.get(), len);
        } catch (const std::exception &e) {
            c->stop.store(true);
            std::cerr << "[rpc-error] " << tag << " reply " << method << ": " << e.what() << "\n";
            return;
        }
        if (!err.empty()) {
            std::cerr << "[rpc-error] " << tag << " " << method << ": " << err << "\n";
        }
    };
}

} /* anonymous namespace */

void run_rdma_listener_polled(const std::string &bind_host, int port, const char *tag,
                              const RpcAsyncDispatcher &async_dispatch,
                              const RpcMethodDispatcher &sync_dispatch,
                              const std::function<void()> &after_sweep,
                              std::atomic<bool> *stop_flag) {
    rdma_event_channel *ec = rdma_create_event_channel();
    if (ec == nullptr) { fail("rdma_create_event_channel"); }
    /* 폴러가 CM 이벤트를 기다리지 않고 매 바퀴 확인한다 */
    int fl = ::fcntl(ec->fd, F_GETFL);
    if (fl < 0 || ::fcntl(ec->fd, F_SETFL, fl | O_NONBLOCK) < 0) { fail("fcntl(O_NONBLOCK)"); }

    rdma_cm_id *listener = nullptr;
    if (rdma_create_id(ec, &listener, nullptr, RDMA_PS_TCP) != 0) { fail("rdma_create_id"); }

    sockaddr_in sin{};
    sin.sin_family = AF_INET;
    sin.sin_port = htons(static_cast<uint16_t>(port));
    sin.sin_addr.s_addr = INADDR_ANY;
    if (!bind_host.empty() && bind_host != "0.0.0.0") {
        if (::inet_pton(AF_INET, bind_host.c_str(), &sin.sin_addr) != 1) {
            throw std::runtime_error("rdma: bind address '" + bind_host +
                                      "' is not an IPv4 address (RDMA needs the "
                                      "IPoIB address, not a hostname)");
        }
    }
    if (rdma_bind_addr(listener, reinterpret_cast<sockaddr *>(&sin)) != 0) {
        int e = errno;
        std::string where = (bind_host.empty() ? std::string("0.0.0.0") : bind_host) +
                            ":" + std::to_string(port);
        throw std::runtime_error(
            "rdma: rdma_bind_addr(" + where + "): " + std::strerror(e) +
            " -- RDMA 포트 공간은 ss 에 안 보인다. 같은 포트를 쓰는 리스너가"
            " 있는지 `rdma resource show cm_id | grep :" + std::to_string(port) +
            "` 로 확인할 것");
    }
    if (rdma_listen(listener, 16) != 0) { fail("rdma_listen"); }

    /* conns: 모든 연결 (리스너가 끝날 때까지 보관 -- run_rdma_listener 와 같다).
     * active: 폴러가 CQ 를 도는 연결. 끊기거나 승격되면 빠진다. */
    std::vector<std::shared_ptr<RdmaConn>> conns;
    std::vector<std::shared_ptr<RdmaConn>> active;
    std::vector<std::thread> promoted;

    auto drop_active = [&active](RdmaConn *c) {
        for (size_t i = 0; i < active.size(); i++) {
            if (active[i].get() == c) {
                active.erase(active.begin() + static_cast<long>(i));
                return;
            }
        }
    };

    while (stop_flag == nullptr || !stop_flag->load()) {
        /* ---- CM 이벤트 (연결 수락·성립·끊김) ---- */
        rdma_cm_event *ev = nullptr;
        while (rdma_get_cm_event(ec, &ev) == 0) {
            rdma_cm_event_type type = ev->event;
            rdma_cm_id *cid = ev->id;
            rdma_ack_cm_event(ev);

            if (type == RDMA_CM_EVENT_CONNECT_REQUEST) {
                auto c = std::make_shared<RdmaConn>();
                try {
                    setup_conn(c.get(), cid);
                    post_recv(c.get());
                    rdma_conn_param cp{};
                    cp.initiator_depth = 1;
                    cp.responder_resources = 1;
                    cp.rnr_retry_count = 7;
                    if (rdma_accept(cid, &cp) != 0) { fail("rdma_accept"); }
                } catch (const std::exception &e) {
                    std::cerr << "[rpc-error] " << tag << " accept failed: " << e.what() << "\n";
                    rdma_reject(cid, nullptr, 0);
                    c->id = nullptr;   /* cid 소유권을 넘기지 않는다 */
                    continue;
                }
                cid->context = c.get();
                conns.push_back(std::move(c));
            } else if (type == RDMA_CM_EVENT_ESTABLISHED) {
                auto *raw = static_cast<RdmaConn *>(cid->context);
                for (auto &c : conns) {
                    if (c.get() == raw) { active.push_back(c); break; }
                }
            } else if (type == RDMA_CM_EVENT_DISCONNECTED) {
                auto *raw = static_cast<RdmaConn *>(cid->context);
                if (raw != nullptr) {
                    raw->stop.store(true);   /* 승격된 연결의 스레드도 이것으로 끝난다 */
                    drop_active(raw);
                }
            }
        }

        /* ---- 연결마다 완료 하나씩 ---- */
        for (size_t i = 0; i < active.size(); ) {
            std::shared_ptr<RdmaConn> c = active[i];
            ibv_wc wc{};
            int n = ibv_poll_cq(c->cq, 1, &wc);
            if (n == 0) { i++; continue; }
            if (n < 0 || wc.status != IBV_WC_SUCCESS) {
                if (!c->stop.load()) {
                    std::cerr << "[rpc-error] " << tag << " connection closed: "
                              << (n < 0 ? "ibv_poll_cq failed" : ibv_wc_status_str(wc.status)) << "\n";
                }
                c->stop.store(true);
                active.erase(active.begin() + static_cast<long>(i));
                continue;
            }
            if (wc.opcode != IBV_WC_RECV) { i++; continue; }   /* 직전 응답의 SEND 완료 */
#if RAFT_TIMING
            const int64_t recv_ns = stamp_now_ns();
#else
            const int64_t recv_ns = 0;
#endif

            std::string method;
            std::vector<uint8_t> body;
            try {
                decode_frame(c.get(), wc.byte_len, method, body);
            } catch (const std::exception &e) {
                std::cerr << "[rpc-error] " << tag << " bad frame: " << e.what() << "\n";
                c->stop.store(true);
                active.erase(active.begin() + static_cast<long>(i));
                continue;
            }

            RpcReply reply = make_polled_reply(c, tag, method, recv_ns);
            AsyncDispatchResult res = AsyncDispatchResult::Handled;
            try {
                res = async_dispatch(method, body, reply);
            } catch (const std::exception &e) {
                reply(e.what(), {});
            }
            if (res == AsyncDispatchResult::Promote) {
                /* 전용 스레드로: 이 요청을 sync_dispatch 로 처리하고 기존 루프를 돈다 */
                active.erase(active.begin() + static_cast<long>(i));
                promoted.emplace_back([c, tag, &sync_dispatch, method, body, reply, recv_ns]() {
                    t_serve_recv_ns = recv_ns;   /* 승격된 첫 요청도 F_rx 를 잴 수 있게 */
                    std::string err;
                    std::vector<uint8_t> rsp_body;
                    try {
                        if (!sync_dispatch(method, body, rsp_body)) {
                            err = "unregistered method: " + method;
                        }
                    } catch (const std::exception &e) {
                        err = e.what();
                    }
                    reply(err, rsp_body);
                    serve_rdma_connection(c.get(), tag, sync_dispatch);
                });
                continue;
            }
            i++;
        }

        if (after_sweep) {
            after_sweep();
        }
    }

    for (auto &c : conns) { c->stop.store(true); }
    for (auto &t : promoted) { if (t.joinable()) { t.join(); } }
    conns.clear();

    rdma_destroy_id(listener);
    rdma_destroy_event_channel(ec);
}

const RpcCallStamps &rdma_last_call_stamps() { return t_call_stamps; }

int64_t rdma_serve_recv_ns() { return t_serve_recv_ns; }
int64_t rdma_serve_decoded_ns() { return t_serve_decoded_ns; }

bool rdma_devices_available() {
    int num = 0;
    ibv_device **list = ibv_get_device_list(&num);
    if (list == nullptr) { return false; }
    ibv_free_device_list(list);
    return num > 0;
}

} /* namespace nvmeof_raft */
