#ifndef RAFT_RPC_LISTENER_H
#define RAFT_RPC_LISTENER_H

#include "raft_wire_codec.h"

#include <atomic>
#include <cstring>
#include <functional>
#include <iostream>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include <sys/socket.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <unistd.h>

/* ============================================================
 * RPC 리스너 -- Raft 노드와 스토리지(blockcopy) 노드가 공유한다.
 *
 * 리팩토링 전에는 이 파일의 내용이 raft_tcp_server.h와
 * raft_blockcopy_tcp_server.h에 **두 벌로 복사**되어 있었다. 두 accept
 * 루프의 diff는 12줄뿐이었고 그 12줄은 전부 함수명, 에러 문자열 안의
 * 함수명, std::thread의 진입 함수였다. serve_connection 쪽도 골격이
 * 100% 같고 메서드 디스패치 본문만 달랐다.
 *
 * 복사본이 이미 갈라져 있었다는 증거:
 *   - [rpc-error] 로깅이 raft 쪽에만 있어서 **스토리지 서버의 RPC 에러가
 *     완전히 침묵**했다. 이제 양쪽이 같은 코드를 쓴다.
 *   - accept된 fd의 SO_RCVTIMEO를 지우는 11줄 주석(DECISIONS.md D3)이
 *     두 파일에 한 글자도 다르지 않게 중복돼, 한쪽만 고치면 즉시
 *     갈라지는 상태였다.
 *
 * 이 헤더는 **raft_server.h를 include하지 않는다.** 예전에는
 * raft_blockcopy_tcp_server.h가 핸드셰이크 함수 두 개를 쓰려고
 * raft_tcp_server.h를 include했고, 그 바람에 스토리지 서버 바이너리가
 * Raft Server(620줄) 전체를 컴파일했다 -- 정작 build.sh는 그 바이너리에
 * core/를 링크하지 않으므로, inline 함수가 그 TU에서 미사용이라
 * emit이 생략되는 것에만 의존하는 취약한 상태였다.
 * ============================================================ */

namespace nvmeof_raft {

/* ---- HTTP CONNECT 핸드셰이크 (Go net/rpc DialHTTP 호환) ---------------- */

void send_http_connect_ok(int fd);

void consume_http_connect_request(int fd);

/* ---- 요청 body 뷰 (2026-11-24, L1) ---------------------------------------
 * 디스패처가 받는 요청 body. 바이트를 소유하지 않는다 -- RDMA 서버는 recv_buf 를 그대로
 * 가리키고(복사 없음), TCP 는 받은 vector 를 가리킨다. 디스패치가 끝날 때까지만 유효하다
 * (RDMA 는 디스패치 뒤에 그 recv_buf 로 다음 요청을 받는다). 남겨야 할 바이트는 복사할 것.
 * vector 에서 암시적으로 만들어지므로 vector 를 넘기던 호출부는 그대로 컴파일된다. */
struct RpcBody {
    RpcBody(const std::vector<uint8_t> &v) : ptr_(v.data()), len_(v.size()) {}   /* NOLINT: 암시적 변환 의도 */
    RpcBody(const uint8_t *p, size_t n) : ptr_(p), len_(n) {}
    const uint8_t *data() const { return ptr_; }
    size_t size() const { return len_; }
    bool empty() const { return len_ == 0; }
private:
    const uint8_t *ptr_;
    size_t len_;
};

/* ---- AENet 분해용 (2026-11-24) -------------------------------------------
 * TCP 서버: 이 스레드가 지금 디스패치 중인 요청의 body 를 다 읽은 시각 (steady_clock epoch ns).
 * TCP 서버 스레드가 아니거나 RAFT_TIMING=0 이면 0. RDMA 쪽은 rdma_serve_recv_ns. */
int64_t tcp_serve_recv_ns();

/* ---- 메서드 디스패처 ---------------------------------------------------
 * 요청 body(직렬화된 protobuf)를 받아 응답 body를 채운다.
 * 반환: 처리했으면 true, 등록되지 않은 메서드면 false
 *       (호출자가 "unregistered method" 에러로 응답한다).
 * 예외를 던지면 그 메시지가 RPC 에러로 클라이언트에 전달된다. */
using RpcMethodDispatcher =
    std::function<bool(const std::string &method,
                       RpcBody req_body,
                       std::vector<uint8_t> &rsp_body)>;

/* ---- 커넥션 하나를 끝까지 처리한다 (커넥션당 스레드 하나) --------------
 * 반환 시 fd를 닫는다. tag는 로그 접두사에만 쓰인다("raft"/"blockcopy"). */
void serve_rpc_connection(int fd, const char *tag, const RpcMethodDispatcher &dispatch);

/* ---- accept 루프 -------------------------------------------------------
 * stop_flag != nullptr이면 listen fd에 200ms 수신 타임아웃을 걸어
 * 주기적으로 플래그를 확인한다. nullptr이면 무한 블로킹.
 * on_connection은 accept된 fd의 소유권을 넘겨받는다 (닫을 책임까지). */
void run_rpc_listener(int port, const char *tag, const std::function<void(int)> &on_connection, std::atomic<bool> *stop_flag = nullptr);

/* ---- 폴링 서버의 공통 계약 (RDMA run_rdma_listener_polled, TCP run_rpc_listener_polled) ----
 * async_dispatch 반환:
 *   Handled  이 요청을 맡았다. reply 를 (지금 또는 나중에, 어느 스레드에서든) 정확히 한 번 부른다.
 *   Promote  이 연결을 전용 스레드로 넘긴다 (팔로워로 오는 AE/RequestVote 처럼 오래 걸리거나
 *            블록하는 메서드). 그 스레드가 이 요청부터 sync_dispatch 로 처리하고 연결당 루프를 돈다.
 *            body 를 건드리지 않고 반환해야 한다.
 * after_sweep: 폴러가 한 바퀴를 돌 때마다 부른다 (raft_node 는 persist 워커를 깨운다). */
using RpcReply = std::function<void(const std::string &err, const std::vector<uint8_t> &rsp_body)>;
enum class AsyncDispatchResult { Handled, Promote };
using RpcAsyncDispatcher =
    std::function<AsyncDispatchResult(const std::string &method, std::vector<uint8_t> &body,
                                      const RpcReply &reply)>;

/* ---- TCP 폴링 서버 (raft_node 전용, 2026-11-19) ----------------------------
 * 스레드 하나가 epoll(타임아웃 0, 무한 스핀)로 listen fd 와 모든 연결을 본다. 연결마다 받은
 * 바이트를 모아 HTTP CONNECT 핸드셰이크와 요청 프레임을 직접 꺼낸다 (wire_parse_request).
 * RDMA 폴러(run_rdma_listener_polled)와 같은 구조라 두 전송의 서버 구조가 같다 (D25).
 * 기존 run_rpc_listener / serve_rpc_connection 은 blockcopy 서버가 그대로 쓴다. */
void run_rpc_listener_polled(int port, const char *tag,
                             const RpcAsyncDispatcher &async_dispatch,
                             const RpcMethodDispatcher &sync_dispatch,
                             const std::function<void()> &after_sweep,
                             std::atomic<bool> *stop_flag = nullptr);

} /* namespace nvmeof_raft */

#endif /* RAFT_RPC_LISTENER_H */
