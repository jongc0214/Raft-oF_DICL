#ifndef RAFT_RPC_CONN_H
#define RAFT_RPC_CONN_H

#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <vector>

/* ============================================================
 * 전송 중립 RPC 커넥션.
 *
 * 이 헤더는 **core/ 를 전혀 모른다.** 그래서 core 를 링크하지 않는
 * 바이너리(raft_client / raft_blockcopy_server / raft_blkcopy_scale)도
 * 전송을 골라 쓸 수 있다. core 인터페이스(RaftTransport /
 * BlockCopyClient)의 구현은 raft_rpc_clients.h 쪽에 있다.
 * ============================================================ */

namespace nvmeof_raft {

/* ============================================================
 * RpcConn -- 맺어진 커넥션 하나. 요청 한 번 -> 응답 한 번.
 *
 * 구현체는 **커넥션당 직렬화**를 스스로 해야 한다 (여러 스레드가 같은
 * 커넥션으로 동시에 들어온다). TCP 는 RpcClientHandle::call_mu,
 * RDMA 는 QP 당 뮤텍스가 그 역할이다.
 *
 * 실패는 예외로 알린다 (전송 오류 / 원격이 보고한 에러 둘 다).
 * ============================================================ */
/* ============================================================
 * RpcCallStamps -- AENet 분해용 클라이언트 쪽 시각 (2026-11-24). 전송마다 invoke 가 끝날 때
 * 호출한 스레드의 thread_local 에 남긴다 (rdma_last_call_stamps / tcp_last_call_stamps).
 * 시각은 steady_clock epoch ns, 이 프로세스 안에서만 뺀다. 같은 스레드에서 invoke 가 돌아온
 * 직후에만 유효하고, 호출 전에 찍은 시각보다 locked_ns 가 작으면 이번 호출의 값이 아니다.
 *   locked_ns          커넥션 직렬화 뮤텍스(call_mu)를 잡은 순간
 *   posted_ns          요청을 전송에 넘긴 순간 (RDMA: post_send 반환, TCP: writev 직전)
 *   recv_ns            응답 도착을 안 순간 (RDMA: RECV 완료를 꺼냄, TCP: 응답 헤더를 읽음)
 *   peer_residence_ns  응답 헤더에 실려 온 서버 체류 시간 (요청 수신 -> 응답 송신 직전)
 * RAFT_TIMING=0 이면 전부 0 이다.
 * ============================================================ */
struct RpcCallStamps {
    int64_t locked_ns = 0;
    int64_t framed_ns = 0;   /* [DIAG split] call_mu 뒤 프레임 헤더(RDMA) / 버퍼 준비(TCP)가 끝난 순간 */
    int64_t filled_ns = 0;   /* [DIAG split] body 를 전송 버퍼에 다 쓴 순간 */
    int64_t posted_ns = 0;
    int64_t recv_ns = 0;
    int64_t peer_residence_ns = 0;
};

/* invoke_fill 의 body 작성기: dst 에 body_len 바이트를 정확히 쓴다. */
using RpcBodyFill = std::function<void(uint8_t *dst)>;

class RpcConn {
public:
    virtual ~RpcConn() = default;
    virtual std::vector<uint8_t> invoke(const std::string &method,
                                         const std::vector<uint8_t> &req_body) = 0;

    /* body 를 전송 버퍼에 직접 쓰는 호출 (2026-11-24, L1). RDMA 는 등록된 send_buf 에 바로
     * 쓰게 해서 중간 vector 와 그 복사를 없앤다. 기본 구현(TCP)은 임시 vector 를 채워 invoke 로
     * 보낸다 -- 바이트도 동작도 예전과 같다. */
    virtual std::vector<uint8_t> invoke_fill(const std::string &method, size_t body_len,
                                              const RpcBodyFill &fill) {
        std::vector<uint8_t> body(body_len);
        fill(body.data());
        return invoke(method, body);
    }
};

/* 주소("host:port")를 받아 커넥션을 맺는다. 실패 시 예외. */
using RpcDial = std::function<std::shared_ptr<RpcConn>(const std::string &address)>;

/* 전송 종류. apps/ 의 -transport 플래그가 이걸 고른다.
 * **기본값은 Rdma 다** -- 이 클러스터의 모든 멤버가 EDR IB 로 붙어 있고,
 * TCP 는 IB 가 없는 호스트를 위한 선택지로 남긴다. */
enum class TransportKind { Rdma, Tcp };

bool parse_transport_kind(const std::string &s, TransportKind *out);
const char *transport_kind_name(TransportKind k);

RpcDial tcp_dialer();
RpcDial rdma_dialer();
RpcDial dialer_for(TransportKind kind);

} /* namespace nvmeof_raft */

#endif /* RAFT_RPC_CONN_H */
