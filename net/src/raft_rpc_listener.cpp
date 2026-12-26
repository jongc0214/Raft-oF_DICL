#include "raft_rpc_listener.h"

#include <chrono>
#include <cstring>
#include <iostream>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include <sys/socket.h>
#include <sys/epoll.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <unistd.h>
#include <fcntl.h>
#include <cerrno>
#include <memory>
#include <mutex>
#include <unordered_map>

/* net/include/raft_rpc_listener.h 의 구현. Raft 노드와 스토리지 노드가 같은 코드를 쓴다. */

namespace nvmeof_raft {

void send_http_connect_ok(int fd) {
    static const char *kResp = "HTTP/1.0 200 Connected to Go RPC\n\n";
    wire_write_all(fd, reinterpret_cast<const uint8_t *>(kResp), strlen(kResp));
}

void consume_http_connect_request(int fd) {
    char buf[256] = {0};
    size_t off = 0;
    while (off < sizeof(buf) - 1) {
        ssize_t n = ::read(fd, buf + off, 1);
        if (n <= 0) {
            throw std::runtime_error("consume_http_connect_request: read failed");
        }
        off += static_cast<size_t>(n);
        if (off >= 2 && buf[off - 1] == '\n' && buf[off - 2] == '\n') {
            return;
        }
    }
}

namespace {

/* AENet 분해용 (raft_rpc_listener.h 의 tcp_serve_recv_ns). RAFT_TIMING=0 이면 0 으로 남는다. */
thread_local int64_t t_tcp_serve_recv_ns = 0;

/* 지금 시각 (steady_clock epoch ns). RAFT_TIMING=0 이면 0 -- 아래 residence 도 0 이 된다. */
int64_t tcp_serve_now_ns() {
#if RAFT_TIMING
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
               std::chrono::steady_clock::now().time_since_epoch()).count();
#else
    return 0;
#endif
}

/* 응답에 실을 체류 시간: 요청 body 를 다 읽은 순간 -> 지금 (응답 쓰기 직전). 모르면 0 */
int64_t tcp_residence_ns(int64_t recv_ns) {
    return recv_ns != 0 ? tcp_serve_now_ns() - recv_ns : 0;
}

}  /* anonymous namespace */

int64_t tcp_serve_recv_ns() { return t_tcp_serve_recv_ns; }

/* 연결 하나의 요청 루프 (핸드셰이크 뒤). 반환 시 fd 를 닫는다.
 * serve_rpc_connection 과, TCP 폴러가 전용 스레드로 넘긴 연결이 같이 쓴다. */
static void serve_rpc_frames(int fd, const char *tag, const RpcMethodDispatcher &dispatch,
                             WireServerCodec &codec) {
    while (true) {
        WireServerCodec::RequestHeader hdr;
        std::vector<uint8_t> body;
        try {
            hdr = codec.read_request_header();
            body = codec.read_request_body();
        } catch (const std::exception &) {
            break;   /* 커넥션 종료 (정상 종료와 구분하지 않는다 -- 원본 동작) */
        }
        /* 요청 전체가 메모리에 들어온 순간 (RDMA 의 RECV 완료에 해당) */
        t_tcp_serve_recv_ns = tcp_serve_now_ns();

        std::vector<uint8_t> rsp_body;
        std::string error;
        try {
            if (!dispatch(hdr.service_method, body, rsp_body)) {
                error = "unregistered method: " + hdr.service_method;
            }
        } catch (const std::exception &e) {
            error = e.what();
        }

        /* 서버 쪽 에러는 이렇게 찍지 않으면 어디에도 안 남는다 --
         * 클라이언트는 "remote error: ..."만 받고, 프레임을 못 쓰면
         * 그마저도 못 본다. */
        if (!error.empty()) {
            std::cerr << "[rpc-error] " << tag << " " << hdr.service_method
                      << ": " << error << std::endl;
        }

        try {
            codec.write_response(hdr.seq, error, rsp_body, tcp_residence_ns(t_tcp_serve_recv_ns));
        } catch (const std::exception &e) {
            std::cerr << "[rpc-error] " << tag << " write_response for "
                      << hdr.service_method << " failed: " << e.what() << std::endl;
            break;
        }
    }
    ::close(fd);
}

void serve_rpc_connection(int fd, const char *tag,
                                  const RpcMethodDispatcher &dispatch) {
    try {
        consume_http_connect_request(fd);
        send_http_connect_ok(fd);
    } catch (const std::exception &e) {
        std::cerr << "[warn] " << tag << " handshake failed: " << e.what() << std::endl;
        ::close(fd);
        return;
    }

    WireServerCodec codec(fd);
    serve_rpc_frames(fd, tag, dispatch, codec);
}

void run_rpc_listener(int port, const char *tag,
                             const std::function<void(int)> &on_connection,
                             std::atomic<bool> *stop_flag) {
    const std::string where = std::string("run_rpc_listener(") + tag + ")";

    int listen_fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (listen_fd < 0) {
        throw std::runtime_error(where + ": socket() failed");
    }
    int one = 1;
    setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));

    struct sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port = htons(static_cast<uint16_t>(port));

    if (::bind(listen_fd, reinterpret_cast<struct sockaddr *>(&addr), sizeof(addr)) != 0) {
        ::close(listen_fd);
        throw std::runtime_error(where + ": bind() failed on port " + std::to_string(port));
    }
    if (::listen(listen_fd, 16) != 0) {
        ::close(listen_fd);
        throw std::runtime_error(where + ": listen() failed");
    }

    if (stop_flag != nullptr) {
        struct timeval tv{};
        tv.tv_sec = 0;
        tv.tv_usec = 200 * 1000;
        setsockopt(listen_fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    }

    while (stop_flag == nullptr || !stop_flag->load()) {
        int conn_fd = ::accept(listen_fd, nullptr, nullptr);
        if (conn_fd < 0) {
            if (stop_flag != nullptr) {
                continue;
            }
            break;
        }
        /* [수정-3] accept()로 얻은 fd에서 SO_RCVTIMEO를 반드시 지운다.
         * Linux가 listen 소켓의 타임아웃을 accept된 소켓에 상속시키기
         * 때문이다. 지우지 않으면 롱리브드 RPC 커넥션이 200ms마다 죽어
         * RequestVote가 거의 항상 실패하고 선거가 끝나지 않는다.
         * 자세한 경위는 DECISIONS.md D3. */
        struct timeval no_timeout{};
        setsockopt(conn_fd, SOL_SOCKET, SO_RCVTIMEO, &no_timeout, sizeof(no_timeout));

        int one2 = 1;
        setsockopt(conn_fd, IPPROTO_TCP, TCP_NODELAY, &one2, sizeof(one2));

        std::thread([on_connection, conn_fd]() { on_connection(conn_fd); }).detach();
    }
    ::close(listen_fd);
}

/* ============================================================
 * TCP 폴링 서버 (헤더 주석)
 * ============================================================ */
namespace {

/* 폴러가 보는 연결 하나. 응답은 아무 스레드(apply 워커 등)에서나 오므로 쓰기와 닫기를
 * write_mu 로 묶는다 -- 닫힌 뒤 같은 번호로 재사용된 fd 에 쓰지 않게 한다. */
struct PolledTcpConn {
    int fd = -1;
    bool handshaken = false;
    std::vector<uint8_t> in;   /* 받은 바이트. [in_head, in.size()) 가 아직 처리하지 않은 부분 */
    size_t in_head = 0;
    std::mutex write_mu;
    bool closed = false;       /* write_mu 아래 */
};

void close_polled_conn(PolledTcpConn &c) {
    std::lock_guard<std::mutex> g(c.write_mu);
    if (!c.closed) {
        c.closed = true;
        ::close(c.fd);
    }
}

RpcReply make_tcp_polled_reply(const std::shared_ptr<PolledTcpConn> &c, uint64_t seq,
                               const char *tag, const std::string &method, int64_t recv_ns) {
    return [c, seq, tag, method, recv_ns](const std::string &err, const std::vector<uint8_t> &rsp_body) {
        if (!err.empty()) {
            std::cerr << "[rpc-error] " << tag << " " << method << ": " << err << std::endl;
        }
        std::lock_guard<std::mutex> g(c->write_mu);
        if (c->closed) {
            return;   /* 끊긴 연결: 버린다 */
        }
        try {
            wire_write_response(c->fd, seq, err, rsp_body, tcp_residence_ns(recv_ns));
        } catch (const std::exception &e) {
            std::cerr << "[rpc-error] " << tag << " write_response for " << method
                      << " failed: " << e.what() << std::endl;
        }
    };
}

/* HTTP CONNECT 요청 끝("\n\n")의 다음 위치, 없으면 0 */
size_t find_handshake_end(const std::vector<uint8_t> &in, size_t head) {
    for (size_t i = head + 1; i < in.size(); i++) {
        if (in[i] == '\n' && in[i - 1] == '\n') {
            return i + 1;
        }
    }
    return 0;
}

} /* anonymous namespace */

void run_rpc_listener_polled(int port, const char *tag,
                             const RpcAsyncDispatcher &async_dispatch,
                             const RpcMethodDispatcher &sync_dispatch,
                             const std::function<void()> &after_sweep,
                             std::atomic<bool> *stop_flag) {
    const std::string where = std::string("run_rpc_listener_polled(") + tag + ")";

    int listen_fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (listen_fd < 0) {
        throw std::runtime_error(where + ": socket() failed");
    }
    int one = 1;
    setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
    struct sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port = htons(static_cast<uint16_t>(port));
    if (::bind(listen_fd, reinterpret_cast<struct sockaddr *>(&addr), sizeof(addr)) != 0) {
        ::close(listen_fd);
        throw std::runtime_error(where + ": bind() failed on port " + std::to_string(port));
    }
    /* 클라이언트 수십 개가 동시에 붙는다 (run_rpc_listener 의 16 은 accept 전용 스레드 전제) */
    if (::listen(listen_fd, 256) != 0) {
        ::close(listen_fd);
        throw std::runtime_error(where + ": listen() failed");
    }
    ::fcntl(listen_fd, F_SETFL, ::fcntl(listen_fd, F_GETFL) | O_NONBLOCK);

    int ep = ::epoll_create1(0);
    if (ep < 0) {
        ::close(listen_fd);
        throw std::runtime_error(where + ": epoll_create1 failed");
    }
    struct epoll_event lev{};
    lev.events = EPOLLIN;
    lev.data.ptr = nullptr;   /* nullptr = listen fd */
    ::epoll_ctl(ep, EPOLL_CTL_ADD, listen_fd, &lev);

    std::unordered_map<PolledTcpConn *, std::shared_ptr<PolledTcpConn>> conns;
    std::vector<std::thread> promoted;
    std::vector<uint8_t> rbuf(kWireReaderBufBytes);
    struct epoll_event evs[64];

    auto drop = [&](PolledTcpConn *raw) {
        ::epoll_ctl(ep, EPOLL_CTL_DEL, raw->fd, nullptr);
        close_polled_conn(*raw);
        conns.erase(raw);
    };

    while (stop_flag == nullptr || !stop_flag->load()) {
        int nev = ::epoll_wait(ep, evs, 64, 0);   /* 타임아웃 0: 스핀 (RDMA 폴러와 같은 정책) */
        for (int k = 0; k < nev; k++) {
            /* ---- 새 연결 ---- */
            if (evs[k].data.ptr == nullptr) {
                for (;;) {
                    int fd = ::accept(listen_fd, nullptr, nullptr);
                    if (fd < 0) {
                        break;   /* EAGAIN: 다 받았다 */
                    }
                    /* [수정-3] listen 소켓의 타임아웃이 상속되지 않게 지운다 (DECISIONS.md D3) */
                    struct timeval no_timeout{};
                    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &no_timeout, sizeof(no_timeout));
                    int one2 = 1;
                    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one2, sizeof(one2));
                    auto c = std::make_shared<PolledTcpConn>();
                    c->fd = fd;
                    struct epoll_event cev{};
                    cev.events = EPOLLIN;
                    cev.data.ptr = c.get();
                    if (::epoll_ctl(ep, EPOLL_CTL_ADD, fd, &cev) != 0) {
                        ::close(fd);
                        continue;
                    }
                    conns.emplace(c.get(), std::move(c));
                }
                continue;
            }

            auto it = conns.find(static_cast<PolledTcpConn *>(evs[k].data.ptr));
            if (it == conns.end()) {
                continue;   /* 이번 바퀴에서 이미 닫혔다 */
            }
            std::shared_ptr<PolledTcpConn> c = it->second;

            /* ---- 받을 수 있는 만큼 받는다 (소켓은 블로킹, 읽기만 MSG_DONTWAIT) ---- */
            bool gone = false;
            for (;;) {
                ssize_t n = ::recv(c->fd, rbuf.data(), rbuf.size(), MSG_DONTWAIT);
                if (n > 0) {
                    c->in.insert(c->in.end(), rbuf.data(), rbuf.data() + n);
                    if (static_cast<size_t>(n) < rbuf.size()) {
                        break;
                    }
                    continue;
                }
                if (n < 0 && errno == EINTR) {
                    continue;
                }
                if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
                    break;
                }
                gone = true;   /* 0 = 상대가 닫음, 그 밖의 오류 */
                break;
            }

            /* ---- 핸드셰이크 ---- */
            if (!c->handshaken) {
                size_t end = find_handshake_end(c->in, c->in_head);
                if (end != 0) {
                    try {
                        std::lock_guard<std::mutex> g(c->write_mu);
                        send_http_connect_ok(c->fd);
                    } catch (const std::exception &e) {
                        std::cerr << "[warn] " << tag << " handshake failed: " << e.what() << std::endl;
                        gone = true;
                    }
                    c->in_head = end;
                    c->handshaken = true;
                }
            }

            /* ---- 완성된 요청 프레임마다 ---- */
            bool promoted_now = false;
            while (!gone && c->handshaken) {
                WireRequestFrame f;
                size_t used = 0;
                try {
                    used = wire_parse_request(c->in.data() + c->in_head, c->in.size() - c->in_head, f);
                } catch (const std::exception &e) {
                    std::cerr << "[rpc-error] " << tag << " bad frame: " << e.what() << std::endl;
                    gone = true;
                    break;
                }
                if (used == 0) {
                    break;   /* 덜 왔다 */
                }
                c->in_head += used;
                const int64_t recv_ns = tcp_serve_now_ns();   /* 요청 프레임이 다 모인 순간 */

                RpcReply reply = make_tcp_polled_reply(c, f.seq, tag, f.method, recv_ns);
                AsyncDispatchResult res = AsyncDispatchResult::Handled;
                try {
                    res = async_dispatch(f.method, f.body, reply);
                } catch (const std::exception &e) {
                    reply(e.what(), {});
                }
                if (res == AsyncDispatchResult::Promote) {
                    /* 전용 스레드로: 남은 바이트를 넘겨 이 요청부터 기존 연결당 루프로 */
                    std::vector<uint8_t> leftover(c->in.begin() + static_cast<long>(c->in_head), c->in.end());
                    ::epoll_ctl(ep, EPOLL_CTL_DEL, c->fd, nullptr);
                    conns.erase(c.get());
                    const int fd = c->fd;
                    /* sync_dispatch 는 값으로: 승격 스레드는 종료 때 떼어 두므로 이 함수보다 오래 산다 */
                    promoted.emplace_back([fd, tag, sync_dispatch, f, leftover, recv_ns]() {
                        WireServerCodec codec(fd, leftover);
                        t_tcp_serve_recv_ns = recv_ns;   /* 승격된 첫 요청도 F_rx 를 잴 수 있게 */
                        std::string err;
                        std::vector<uint8_t> rsp_body;
                        try {
                            if (!sync_dispatch(f.method, f.body, rsp_body)) {
                                err = "unregistered method: " + f.method;
                            }
                        } catch (const std::exception &e) {
                            err = e.what();
                        }
                        if (!err.empty()) {
                            std::cerr << "[rpc-error] " << tag << " " << f.method << ": " << err << std::endl;
                        }
                        try {
                            codec.write_response(f.seq, err, rsp_body, tcp_residence_ns(recv_ns));
                        } catch (const std::exception &e) {
                            std::cerr << "[rpc-error] " << tag << " write_response for "
                                      << f.method << " failed: " << e.what() << std::endl;
                            ::close(fd);
                            return;
                        }
                        serve_rpc_frames(fd, tag, sync_dispatch, codec);   /* 끝에서 fd 를 닫는다 */
                    });
                    promoted_now = true;
                    break;
                }
            }
            if (promoted_now) {
                continue;
            }

            /* 처리한 앞부분을 버린다 */
            if (c->in_head == c->in.size()) {
                c->in.clear();
                c->in_head = 0;
            } else if (c->in_head > (1u << 20)) {
                c->in.erase(c->in.begin(), c->in.begin() + static_cast<long>(c->in_head));
                c->in_head = 0;
            }
            if (gone) {
                drop(c.get());
            }
        }

        if (after_sweep) {
            after_sweep();
        }
    }

    /* 종료: 폴러가 가진 연결을 닫는다. 승격 스레드는 run_rpc_listener 처럼 떼어 둔다
     * (연결당 루프는 스핀 recv 라 stop 을 보지 않는다 -- 기존 accept 루프와 같은 처리). */
    for (auto &kv : conns) {
        ::epoll_ctl(ep, EPOLL_CTL_DEL, kv.second->fd, nullptr);
        close_polled_conn(*kv.second);
    }
    conns.clear();
    for (auto &t : promoted) {
        if (t.joinable()) {
            t.detach();
        }
    }
    ::close(ep);
    ::close(listen_fd);
}

} /* namespace nvmeof_raft */
