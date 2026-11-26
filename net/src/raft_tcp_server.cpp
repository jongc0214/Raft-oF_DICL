#include "raft_tcp_server.h"
#include "raft_rdma_transport.h"
#include "raft_basics.h"   /* RAFT_TIMING 기본값 */

#include "raft_statemachine_hash.h"
#include "raft_wire_codec.h"
#include "raft_proto_conv.h"
#include "raft_rpc_methods.h"
#include "raft_cpu_affinity.h"

#include <cstdio>
#include <cstring>
#include <string>
#include <vector>
#include <utility>

/* net/include/raft_tcp_server.h 의 구현. 선언은 그 헤더를 볼 것.
 *
 * **이 파일만 core 심볼을 필요로 한다** (Server::apply / apply_timed /
 * handle_append_entries_request / handle_request_vote_request / prof).
 * 그래서 NET_SRCS(= raft_node 전용 그룹)에 들어가고, raft_client 나
 * raft_blockcopy_server 가 실수로 이 그룹을 링크하면 즉시 undefined 가 난다.
 *
 * 예전에는 이 구현이 헤더에 inline 으로 있었다 -- 프로젝트에서 "헤더의
 * inline 이 다른 TU 의 심볼을 부르는" 마지막 사례였다. */

namespace nvmeof_raft {

bool dispatch_client_method(const std::string &method,
                                    RpcBody body,
                                    std::vector<uint8_t> &rsp_body,
                                    Server *server) {
    auto serialize = [&rsp_body](const auto &msg) {
        rsp_body.resize(static_cast<size_t>(msg.ByteSizeLong()));
        msg.SerializeToArray(rsp_body.data(), static_cast<int>(rsp_body.size()));
    };

    if (method == rpc_method::kClientApply) {
        rpcproto::ClientApplyRequest proto_req;
        proto_req.ParseFromArray(body.data(), static_cast<int>(body.size()));
        ClientApplyRequest req;
        client_apply_request_from_proto(proto_req, req);

        bool busy = false;
        const auto apply_t0 = std::chrono::steady_clock::now();
        ApplyResult res = server->apply(std::move(req.commands), &busy);
        const int64_t apply_ns =
            std::chrono::duration_cast<std::chrono::nanoseconds>(
                std::chrono::steady_clock::now() - apply_t0).count();

        ClientApplyResponse rsp;
        rsp.error = res.error;
        rsp.busy = busy;
        rsp.retry_after_ms = busy ? apply_busy_retry_after_ms() : 0;
        rsp.latency_ns = apply_ns;

        rpcproto::ClientApplyResponse proto_rsp;
        client_apply_response_to_proto(rsp, &proto_rsp);
        serialize(proto_rsp);
        return true;
    }

    if (method == rpc_method::kClientApplyTimed) {
        rpcproto::ClientApplyTimedRequest proto_req;
        proto_req.ParseFromArray(body.data(), static_cast<int>(body.size()));
        ClientApplyTimedRequest req;
        client_apply_timed_request_from_proto(proto_req, req);

        bool busy = false;
        ApplyTimings t;
        ApplyResult res = server->apply_timed(std::move(req.commands), &t, &busy);

        ClientApplyTimedResponse rsp;
        rsp.error = res.error;
        rsp.busy = busy;
        rsp.retry_after_ms = busy ? apply_busy_retry_after_ms() : 0;
        rsp.l_handler_ns = t.l_handler_ns;
        rsp.l_persist_ns = t.l_persist_ns;
        rsp.ae_net_ns = t.ae_net_ns;
        rsp.f_handler_ns = t.f_handler_ns;
        rsp.repl_net_ns = t.repl_net_ns;
        rsp.replication_ns = t.storage_io_ns;   /* 원본 Replication = StorageIO */
        rsp.quorum_wait_ns = t.quorum_wait_ns;
        rsp.total_ns = t.total_ns;
        rsp.storage_read_ns = t.storage_read_ns;
        rsp.storage_write_ns = t.storage_write_ns;
        rsp.storage_sync_ns = t.storage_sync_ns;
        rsp.ae_l_ser_ns = t.ae_l_ser_ns;
        rsp.ae_l_lock_ns = t.ae_l_lock_ns;
        rsp.ae_l_enc_ns = t.ae_l_enc_ns;
        rsp.ae_wire_ns = t.ae_wire_ns;
        rsp.ae_f_rx_ns = t.ae_f_rx_ns;
        rsp.ae_f_tx_ns = t.ae_f_tx_ns;
        rsp.ae_l_rx_ns = t.ae_l_rx_ns;

        rpcproto::ClientApplyTimedResponse proto_rsp;
        client_apply_timed_response_to_proto(rsp, &proto_rsp);
        serialize(proto_rsp);
        return true;
    }

    if (method == rpc_method::kClientEcho) {
        rpcproto::ClientEchoRequest proto_req;
        proto_req.ParseFromArray(body.data(), static_cast<int>(body.size()));
        ClientEchoRequest req;
        client_echo_request_from_proto(proto_req, req);

        /* 원본: 네트워크/코덱 왕복만 재는 no-op. 받은 바이트 수를 돌려준다 */
        ClientEchoResponse rsp;
        int64_t n = 0;
        for (const auto &c : req.commands) {
            n += static_cast<int64_t>(c.size());
        }
        rsp.n = n;

        rpcproto::ClientEchoResponse proto_rsp;
        client_echo_response_to_proto(rsp, &proto_rsp);
        serialize(proto_rsp);
        return true;
    }

    if (method == rpc_method::kClientGetCommitIndex) {
        ClientGetCommitIndexResponse rsp;
        {
            std::lock_guard<std::mutex> lk(server->mu);
            rsp.commit_index = server->raft.commit_index;
        }
        rpcproto::ClientGetCommitIndexResponse proto_rsp;
        client_get_commit_index_response_to_proto(rsp, &proto_rsp);
        serialize(proto_rsp);
        return true;
    }

    if (method == rpc_method::kClientGetHash) {
        rpcproto::ClientGetHashRequest proto_req;
        proto_req.ParseFromArray(body.data(), static_cast<int>(body.size()));
        ClientGetHashRequest req;
        client_get_hash_request_from_proto(proto_req, req);

        ClientGetHashResponse rsp;
        auto *hsm = dynamic_cast<HashStateMachine *>(server->statemachine.get());
        if (hsm == nullptr) {
            rsp.error = "state machine does not expose a hash";
        } else {
            /* at_count > 0이면 그 개수만큼 apply될 때까지 짧게 기다린다
             * (apply는 apply 워커가 비동기로 하므로 클라이언트가 커밋
             *  직후에 물어보면 아직 덜 반영돼 있을 수 있다) */
            HashStateMachine::Snapshot snap = hsm->snapshot();
            if (req.at_count > 0) {
                for (int i = 0; i < 2000 && snap.count < req.at_count; i++) {
                    std::this_thread::sleep_for(std::chrono::microseconds(500));
                    snap = hsm->snapshot();
                }
            }
            rsp.hash = snap.hash;
            rsp.count = snap.count;
            if (req.at_count > 0 && snap.count != req.at_count) {
                rsp.error = "count " + std::to_string(snap.count) +
                            " != requested " + std::to_string(req.at_count);
            }
        }
        rpcproto::ClientGetHashResponse proto_rsp;
        client_get_hash_response_to_proto(rsp, &proto_rsp);
        serialize(proto_rsp);
        return true;
    }

    if (method == rpc_method::kClientGetAEBatchStats) {
        ClientGetAEBatchStatsResponse rsp;
        rsp.ae_count = server->prof.ae_count.load();
        rsp.ae_entries = server->prof.ae_entries.load();
        rpcproto::ClientGetAEBatchStatsResponse proto_rsp;
        client_get_ae_batch_stats_response_to_proto(rsp, &proto_rsp);
        serialize(proto_rsp);
        return true;
    }

    return false;
}

/* -io-cpus: RPC 연결 스레드(RDMA serve_rdma_connection / TCP serve_connection)는
 * 연결마다 하나이고, 리더 Apply 의 persist 와 normal 팔로워의 링 쓰기를 직접 한다.
 * 스레드마다 첫 RPC 에서 한 번 고정한다 -- 고정은 그 자리에서 이 스레드를 옮기므로
 * 그 RPC 의 I/O 부터 고정된 CPU 의 NVMe-oF 큐로 나간다 (raft_cpu_affinity.h). */
static void pin_rpc_thread_once(const Server *server) {
    thread_local bool done = false;
    if (done) { return; }
    done = true;
    const std::vector<int> &cpus = server->io.io_cpus;
    if (cpus.empty()) { return; }
    int rc = pin_current_thread(cpus);
    if (rc != 0) {
        std::fprintf(stderr, "[WARN] -io-cpus %s: pthread_setaffinity_np failed (%s) -- "
                     "this RPC thread stays unpinned\n",
                     format_cpu_list(cpus).c_str(), std::strerror(rc));
    }
}

bool dispatch_raft_method(Server *server, const std::string &method,
                                  RpcBody body,
                                  std::vector<uint8_t> &rsp_body) {
    pin_rpc_thread_once(server);
    if (method == rpc_method::kAppendEntries) {
        /* body = AppendEntriesRequest proto 전체 (명령 바이트 포함). RDMA 면 body 는 recv_buf 를
         * 가리키므로 파싱이 recv_buf 에서 바로 읽는다 (L1, 중간 vector 복사 없음). */
        rpcproto::AppendEntriesRequest proto_req;
        proto_req.ParseFromArray(body.data(), static_cast<int>(body.size()));
        AppendEntriesRequest req;
        append_entries_request_from_proto(proto_req, req);

        AppendEntriesResponse rsp;
        /* AENet 분해의 F_rx: RECV 완료를 꺼낸 순간 -> 핸들러 직전 (RDMA 서버 스레드만, TCP 는 0) */
#if RAFT_TIMING
        if (const int64_t recv_ns = rdma_serve_recv_ns(); recv_ns != 0) {
            rsp.ae_split.f_rx_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
                std::chrono::steady_clock::now().time_since_epoch()).count() - recv_ns;
        }
#endif
        server->handle_append_entries_request(req, rsp);

        rpcproto::AppendEntriesResponse proto_rsp;
        append_entries_response_to_proto(rsp, &proto_rsp);
        rsp_body.resize(static_cast<size_t>(proto_rsp.ByteSizeLong()));
        proto_rsp.SerializeToArray(rsp_body.data(), static_cast<int>(rsp_body.size()));
        return true;
    }

    if (method == rpc_method::kRequestVote) {
        rpcproto::RequestVoteRequest proto_req;
        proto_req.ParseFromArray(body.data(), static_cast<int>(body.size()));
        RequestVoteRequest req;
        request_vote_request_from_proto(proto_req, req);

        RequestVoteResponse rsp;
        server->handle_request_vote_request(req, rsp);

        rpcproto::RequestVoteResponse proto_rsp;
        request_vote_response_to_proto(rsp, &proto_rsp);
        rsp_body.resize(static_cast<size_t>(proto_rsp.ByteSizeLong()));
        proto_rsp.SerializeToArray(rsp_body.data(), static_cast<int>(rsp_body.size()));
        return true;
    }

    return dispatch_client_method(method, body, rsp_body, server);
}

/* RDMA 폴러용 디스패처 (run_rdma_listener_polled). 클라이언트 apply 는 비동기로 넘기고, 결과가
 * 나오면 done 에서 동기 경로(dispatch_client_method)와 같은 응답을 만들어 보낸다. 바로 답할 수
 * 있는 조회는 폴러에서 처리하고, 나머지(AE/RequestVote, at_count 로 기다리는 GetHash 등)는
 * 연결을 전용 스레드로 넘긴다. */
static AsyncDispatchResult dispatch_client_async(Server *server, const std::string &method,
                                                 std::vector<uint8_t> &body, const RpcReply &reply) {
    /* -io-cpus 고정은 하지 않는다: 리더 persist I/O 는 persist 워커가 하고, 그 워커가 고정된다 */

    if (method == rpc_method::kClientApply) {
        rpcproto::ClientApplyRequest proto_req;
        proto_req.ParseFromArray(body.data(), static_cast<int>(body.size()));
        ClientApplyRequest req;
        client_apply_request_from_proto(proto_req, req);

        const auto apply_t0 = std::chrono::steady_clock::now();
        server->apply_submit(std::move(req.commands), false,
            [reply, apply_t0](const ApplyResult &res, bool busy, const ApplyTimings *) {
                ClientApplyResponse rsp;
                rsp.error = res.error;
                rsp.busy = busy;
                rsp.retry_after_ms = busy ? apply_busy_retry_after_ms() : 0;
                rsp.latency_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
                    std::chrono::steady_clock::now() - apply_t0).count();
                rpcproto::ClientApplyResponse proto_rsp;
                client_apply_response_to_proto(rsp, &proto_rsp);
                std::vector<uint8_t> out(static_cast<size_t>(proto_rsp.ByteSizeLong()));
                proto_rsp.SerializeToArray(out.data(), static_cast<int>(out.size()));
                reply("", out);
            });
        return AsyncDispatchResult::Handled;
    }

    if (method == rpc_method::kClientApplyTimed) {
        rpcproto::ClientApplyTimedRequest proto_req;
        proto_req.ParseFromArray(body.data(), static_cast<int>(body.size()));
        ClientApplyTimedRequest req;
        client_apply_timed_request_from_proto(proto_req, req);

        server->apply_submit(std::move(req.commands), true,
            [reply](const ApplyResult &res, bool busy, const ApplyTimings *tp) {
                ApplyTimings t = (tp != nullptr) ? *tp : ApplyTimings{};
                ClientApplyTimedResponse rsp;
                rsp.error = res.error;
                rsp.busy = busy;
                rsp.retry_after_ms = busy ? apply_busy_retry_after_ms() : 0;
                rsp.l_handler_ns = t.l_handler_ns;
                rsp.l_persist_ns = t.l_persist_ns;
                rsp.ae_net_ns = t.ae_net_ns;
                rsp.f_handler_ns = t.f_handler_ns;
                rsp.repl_net_ns = t.repl_net_ns;
                rsp.replication_ns = t.storage_io_ns;   /* 원본 Replication = StorageIO */
                rsp.quorum_wait_ns = t.quorum_wait_ns;
                rsp.total_ns = t.total_ns;
                rsp.storage_read_ns = t.storage_read_ns;
                rsp.storage_write_ns = t.storage_write_ns;
                rsp.storage_sync_ns = t.storage_sync_ns;
                rsp.ae_l_ser_ns = t.ae_l_ser_ns;
                rsp.ae_l_lock_ns = t.ae_l_lock_ns;
                rsp.ae_l_enc_ns = t.ae_l_enc_ns;
                rsp.ae_wire_ns = t.ae_wire_ns;
                rsp.ae_f_rx_ns = t.ae_f_rx_ns;
                rsp.ae_f_tx_ns = t.ae_f_tx_ns;
                rsp.ae_l_rx_ns = t.ae_l_rx_ns;
                rpcproto::ClientApplyTimedResponse proto_rsp;
                client_apply_timed_response_to_proto(rsp, &proto_rsp);
                std::vector<uint8_t> out(static_cast<size_t>(proto_rsp.ByteSizeLong()));
                proto_rsp.SerializeToArray(out.data(), static_cast<int>(out.size()));
                reply("", out);
            });
        return AsyncDispatchResult::Handled;
    }

    if (method == rpc_method::kClientEcho || method == rpc_method::kClientGetCommitIndex ||
        method == rpc_method::kClientGetAEBatchStats) {
        std::vector<uint8_t> rsp_body;
        dispatch_client_method(method, body, rsp_body, server);
        reply("", rsp_body);
        return AsyncDispatchResult::Handled;
    }

    return AsyncDispatchResult::Promote;
}

void serve_connection(int fd, Server *server) {
    serve_rpc_connection(fd, "raft",
        [server](const std::string &method, RpcBody body,
                 std::vector<uint8_t> &rsp_body) {
            return dispatch_raft_method(server, method, body, rsp_body);
        });
}

void run_tcp_server(int port, Server *server,
                           std::atomic<bool> *stop_flag) {
    run_rpc_listener(port, "raft",
                     [server](int conn_fd) { serve_connection(conn_fd, server); },
                     stop_flag);
}

void run_raft_server(TransportKind kind, const std::string &bind_host, int port,
                      Server *server, std::atomic<bool> *stop_flag) {
    if (kind == TransportKind::Rdma) {
        /* 폴러 하나가 모든 연결을 받는다. 클라이언트 apply 는 비동기, 피어(AE/RequestVote) 연결은
         * 첫 요청에서 전용 스레드로 넘어간다. 바퀴 끝에 persist 워커를 깨워 묶음을 맡긴다. */
        run_rdma_listener_polled(bind_host, port, "raft",
            [server](const std::string &method, std::vector<uint8_t> &body, const RpcReply &reply) {
                return dispatch_client_async(server, method, body, reply);
            },
            [server](const std::string &method, RpcBody body,
                     std::vector<uint8_t> &rsp_body) {
                return dispatch_raft_method(server, method, body, rsp_body);
            },
            [server]() { server->apply_kick(); },
            stop_flag);
        return;
    }
    /* TCP 도 RDMA 와 같은 서버 구조 (D25: 두 전송의 차이를 전송 고유 비용으로만 남긴다) */
    run_rpc_listener_polled(port, "raft",
        [server](const std::string &method, std::vector<uint8_t> &body, const RpcReply &reply) {
            return dispatch_client_async(server, method, body, reply);
        },
        [server](const std::string &method, RpcBody body,
                 std::vector<uint8_t> &rsp_body) {
            return dispatch_raft_method(server, method, body, rsp_body);
        },
        [server]() { server->apply_kick(); },
        stop_flag);
}

} /* namespace nvmeof_raft */
