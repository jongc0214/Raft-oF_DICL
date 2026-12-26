#ifndef RAFT_PROTO_CONV_HPP
#define RAFT_PROTO_CONV_HPP

#include "raft_entry.h"

#include <cstring>
#include <stdexcept>
#include <vector>
#include "raft_blockcopy_server.h"
#include "rpcproto.pb.h"

namespace nvmeof_raft {

/* ============================================================
 * commands 변환 템플릿
 *
 * ClientApplyRequest / ClientApplyTimedRequest / ClientEchoRequest는 셋 다
 * `repeated bytes commands = 1` 하나뿐인 동일한 형태다. 리팩토링 전에는
 * 이 왕복 변환이 **세 번 글자 그대로 복사**되어 있었다.
 * ============================================================ */
template <typename ProtoT>
inline void commands_to_proto(const std::vector<std::vector<uint8_t>> &commands,
                               ProtoT *p) {
    p->clear_commands();
    for (const auto &cmd : commands) {
        p->add_commands(reinterpret_cast<const char *>(cmd.data()), cmd.size());
    }
}

template <typename ProtoT>
inline void commands_from_proto(const ProtoT &p,
                                 std::vector<std::vector<uint8_t>> &commands) {
    commands.clear();
    commands.reserve(static_cast<size_t>(p.commands_size()));
    for (const auto &c : p.commands()) {
        commands.emplace_back(c.begin(), c.end());
    }
}

/* ============================================================
 * Conversions: EntryMeta (proto_codec.go 원본 그대로)
 * ============================================================ */

/* [Push Integration] */
inline void ring_extent_to_proto(const Extent &g, rpcproto::RingExtent *p) {
    p->set_logical(g.logical);
    p->set_physical(g.physical);
    p->set_length(g.length);
}

inline Extent ring_extent_from_proto(const rpcproto::RingExtent &p) {
    return Extent{p.logical(), p.physical(), p.length()};
}

inline void entry_meta_to_proto(const EntryMeta &g, rpcproto::EntryMeta *p,
                                bool with_command = true) {
    p->set_term(g.term);
    p->set_cmd_len(g.cmd_len);
    if (with_command && !g.command.empty()) {
        p->set_command(g.command.data(), g.command.size());
    }
}

inline EntryMeta entry_meta_from_proto(const rpcproto::EntryMeta &p) {
    EntryMeta m;
    m.term = p.term();
    m.cmd_len = p.cmd_len();
    m.command.assign(p.command().begin(), p.command().end());
    return m;
}

/* ============================================================
 * Conversions: WritePBABatch (rpc_rdma.go 원본 그대로.
 * follower -> storage node, destination-side block copy)
 * ============================================================ */

inline void write_pba_batch_request_to_proto(const blockcopy::WritePBABatchReq &g,
                                               rpcproto::WritePBABatchRequest *p) {
    p->mutable_pba_srcs()->Assign(g.pba_srcs.begin(), g.pba_srcs.end());
    p->mutable_pba_dsts()->Assign(g.pba_dsts.begin(), g.pba_dsts.end());
    p->mutable_nbytes()->Assign(g.nbytes.begin(), g.nbytes.end());
    p->set_block_size(g.block_size);
    p->set_src_dev(g.src_dev);
    p->set_dst_dev(g.dst_dev);
}

inline blockcopy::WritePBABatchReq write_pba_batch_request_from_proto(
        const rpcproto::WritePBABatchRequest &p) {
    blockcopy::WritePBABatchReq g;
    g.pba_srcs.assign(p.pba_srcs().begin(), p.pba_srcs().end());
    g.pba_dsts.assign(p.pba_dsts().begin(), p.pba_dsts().end());
    g.nbytes.assign(p.nbytes().begin(), p.nbytes().end());
    g.block_size = p.block_size();
    g.src_dev = p.src_dev();
    g.dst_dev = p.dst_dev();
    return g;
}

inline void write_pba_batch_response_to_proto(const blockcopy::WritePBABatchRsp &g,
                                                rpcproto::WritePBABatchResponse *p) {
    p->set_err(g.error);
    p->set_copy_nanos(g.copy_nanos);
    p->set_read_nanos(g.read_nanos);
    p->set_write_nanos(g.write_nanos);
    p->set_sync_nanos(g.sync_nanos);
}

inline blockcopy::WritePBABatchRsp write_pba_batch_response_from_proto(
        const rpcproto::WritePBABatchResponse &p) {
    blockcopy::WritePBABatchRsp g;
    g.error = p.err();
    g.copy_nanos = p.copy_nanos();
    g.read_nanos = p.read_nanos();
    g.write_nanos = p.write_nanos();
    g.sync_nanos = p.sync_nanos();
    return g;
}

/* ============================================================
 * Conversions: RequestVote (cold path, 원본 그대로)
 * ============================================================ */

inline void request_vote_request_to_proto(const RequestVoteRequest &g,
                                           rpcproto::RequestVoteRequest *p) {
    p->set_term(g.rpc.term);
    p->set_candidate_id(g.candidate_id);
    p->set_last_log_index(g.last_log_index);
    p->set_last_log_term(g.last_log_term);
}

inline void request_vote_request_from_proto(const rpcproto::RequestVoteRequest &p,
                                             RequestVoteRequest &g) {
    g.rpc.term = p.term();
    g.candidate_id = p.candidate_id();
    g.last_log_index = p.last_log_index();
    g.last_log_term = p.last_log_term();
}

inline void request_vote_response_to_proto(const RequestVoteResponse &g,
                                            rpcproto::RequestVoteResponse *p) {
    p->set_term(g.rpc.term);
    p->set_vote_granted(g.vote_granted);
}

inline void request_vote_response_from_proto(const rpcproto::RequestVoteResponse &p,
                                              RequestVoteResponse &g) {
    g.rpc.term = p.term();
    g.vote_granted = p.vote_granted();
}

/* ============================================================
 * Conversions: AppendEntries (hot path, 원본 그대로)
 * ============================================================ */

/* with_commands = false: EntryMeta.command 를 proto 에 싣지 않는다. RPC 경로는 명령 바이트를
 * proto 밖의 payload 로 보낸다 (아래 AE body 형식). */
inline void append_entries_request_to_proto(const AppendEntriesRequest &g,
                                             rpcproto::AppendEntriesRequest *p,
                                             bool with_commands = true) {
    p->set_term(g.rpc.term);
    p->set_leader_id(g.leader_id);
    p->set_prev_log_index(g.prev_log_index);
    p->set_prev_log_term(g.prev_log_term);
    p->set_leader_commit(g.leader_commit);
    p->set_leader_pba_src(g.leader_pba_src);
    p->set_log_block_length(g.log_block_length);
    p->set_num_entries(g.num_entries);
    p->set_slots_per_entry(g.slots_per_entry);
    p->set_start_slot(g.start_slot);
    p->set_leader_dev_index(g.leader_dev_index);
    p->set_data_already_copied(g.data_already_copied);
    p->set_need_extent_map(g.need_extent_map);
    p->set_inline_entries(g.inline_entries);

    p->clear_entry_metas();
    for (const auto &m : g.entry_metas) {
        entry_meta_to_proto(m, p->add_entry_metas(), with_commands);
    }
}

/* ============================================================
 * AppendEntries 요청 body 형식 (2026-11-24, L2 -- TCP/RDMA 공통)
 *
 *   [u32 BE meta_len][AppendEntriesRequest proto (meta_len B)][payload]
 *
 * payload 는 정상경로 명령 바이트를 entry_metas 순서대로 이어 붙인 것이고, proto 의
 * EntryMeta.command 는 비운다 (i 번째 조각의 길이 = cmd_len). 바이트를 protobuf 밖에 두는
 * 이유: bytes 필드는 std::string 을 소유해서 리더는 proto 로 한 번, 직렬화로 한 번 더
 * 복사하고 팔로워는 파싱과 from_proto 에서 두 번 복사한다. 밖에 두면 리더는 전송 버퍼로
 * 한 번 모아 쓰고(gather), 팔로워는 받은 버퍼를 그대로 가리킨다. 블록 복사 모드는 payload 가
 * 비어 있다.
 * ============================================================ */
constexpr size_t kAeBodyHdrBytes = 4;

/* payload 크기 (entry_metas[i].command 길이의 합) */
inline size_t append_entries_payload_bytes(const AppendEntriesRequest &g) {
    size_t n = 0;
    for (const auto &m : g.entry_metas) {
        n += m.command.size();
    }
    return n;
}

/* dst 에 body 전체를 쓴다. meta 는 with_commands = false 로 만든 proto, meta_len 은 그
 * ByteSizeLong(). dst 크기 = kAeBodyHdrBytes + meta_len + append_entries_payload_bytes(g). */
/* 앞부분: [meta_len][메타 proto]. 반환 = payload 를 쓸 위치 */
inline uint8_t *append_entries_body_write_meta(uint8_t *dst, const rpcproto::AppendEntriesRequest &meta,
                                               size_t meta_len) {
    dst[0] = static_cast<uint8_t>(meta_len >> 24);
    dst[1] = static_cast<uint8_t>(meta_len >> 16);
    dst[2] = static_cast<uint8_t>(meta_len >> 8);
    dst[3] = static_cast<uint8_t>(meta_len);
    meta.SerializeWithCachedSizesToArray(dst + kAeBodyHdrBytes);
    return dst + kAeBodyHdrBytes + meta_len;
}

/* 뒷부분: 명령 바이트를 entry_metas 순서대로 이어 붙인다 (gather 복사) */
inline void append_entries_body_write_payload(uint8_t *out, const AppendEntriesRequest &g) {
    for (const auto &m : g.entry_metas) {
        if (!m.command.empty()) {
            std::memcpy(out, m.command.data(), m.command.size());
            out += m.command.size();
        }
    }
}

inline void append_entries_body_write(uint8_t *dst, const rpcproto::AppendEntriesRequest &meta,
                                      size_t meta_len, const AppendEntriesRequest &g) {
    append_entries_body_write_payload(append_entries_body_write_meta(dst, meta, meta_len), g);
}

/* body 를 메타 proto 와 payload 뷰로 나눈다. payload 는 body 를 가리킨다 (복사 없음).
 * 형식이 틀리면 예외 (RPC 에러로 리더에게 간다). */
inline void append_entries_body_parse(const uint8_t *body, size_t len,
                                      rpcproto::AppendEntriesRequest *meta,
                                      const uint8_t **payload, size_t *payload_len) {
    if (len < kAeBodyHdrBytes) {
        throw std::runtime_error("AppendEntries: short body");
    }
    const size_t meta_len = (static_cast<size_t>(body[0]) << 24) | (static_cast<size_t>(body[1]) << 16) |
                            (static_cast<size_t>(body[2]) << 8) | static_cast<size_t>(body[3]);
    if (kAeBodyHdrBytes + meta_len > len) {
        throw std::runtime_error("AppendEntries: meta_len exceeds body");
    }
    if (!meta->ParseFromArray(body + kAeBodyHdrBytes, static_cast<int>(meta_len))) {
        throw std::runtime_error("AppendEntries: bad meta proto");
    }
    *payload = body + kAeBodyHdrBytes + meta_len;
    *payload_len = len - kAeBodyHdrBytes - meta_len;
}

inline void append_entries_request_from_proto(const rpcproto::AppendEntriesRequest &p,
                                               AppendEntriesRequest &g) {
    g.rpc.term = p.term();
    g.leader_id = p.leader_id();
    g.prev_log_index = p.prev_log_index();
    g.prev_log_term = p.prev_log_term();
    g.leader_commit = p.leader_commit();
    g.leader_pba_src = p.leader_pba_src();
    g.log_block_length = p.log_block_length();
    g.num_entries = p.num_entries();
    g.slots_per_entry = p.slots_per_entry();
    g.start_slot = p.start_slot();
    g.leader_dev_index = p.leader_dev_index();
    g.data_already_copied = p.data_already_copied();
    g.need_extent_map = p.need_extent_map();
    g.inline_entries = p.inline_entries();

    g.entry_metas.clear();
    g.entry_metas.reserve(static_cast<size_t>(p.entry_metas_size()));
    for (const auto &pm : p.entry_metas()) {
        g.entry_metas.push_back(entry_meta_from_proto(pm));
    }
}

inline void append_entries_response_to_proto(const AppendEntriesResponse &g,
                                              rpcproto::AppendEntriesResponse *p) {
    p->set_term(g.rpc.term);
    p->set_success(g.success);
    p->set_conflict_term(g.conflict_term);
    p->set_conflict_index(g.conflict_index);
    p->set_handler_duration_nanos(g.handler_duration_ns);
    p->set_f_rx_nanos(g.ae_split.f_rx_ns);
    p->set_f_copy_nanos(g.ae_split.f_copy_ns);
    p->set_f_des_nanos(g.ae_split.f_des_ns);
    p->set_f_pcopy_nanos(g.ae_split.f_pcopy_ns);
    p->set_write_pba_rt_nanos(g.write_pba_rt_ns);
    p->set_storage_copy_nanos(g.storage_copy_ns);
    p->set_push_map_hash(g.push_map_hash);
    p->clear_extent_map();
    for (const auto &e : g.extent_map) {
        ring_extent_to_proto(e, p->add_extent_map());
    }
    p->set_volume_wwid(g.volume_wwid);
    p->set_storage_read_nanos(g.storage_read_ns);
    p->set_storage_write_nanos(g.storage_write_ns);
    p->set_storage_sync_nanos(g.storage_sync_ns);
}

inline void append_entries_response_from_proto(const rpcproto::AppendEntriesResponse &p,
                                                AppendEntriesResponse &g) {
    g.rpc.term = p.term();
    g.success = p.success();
    g.conflict_term = p.conflict_term();
    g.conflict_index = p.conflict_index();
    g.handler_duration_ns = p.handler_duration_nanos();
    g.ae_split.f_rx_ns = p.f_rx_nanos();
    g.ae_split.f_copy_ns = p.f_copy_nanos();
    g.ae_split.f_des_ns = p.f_des_nanos();
    g.ae_split.f_pcopy_ns = p.f_pcopy_nanos();
    g.write_pba_rt_ns = p.write_pba_rt_nanos();
    g.storage_copy_ns = p.storage_copy_nanos();
    g.storage_read_ns = p.storage_read_nanos();
    g.storage_write_ns = p.storage_write_nanos();
    g.storage_sync_ns = p.storage_sync_nanos();
    g.push_map_hash = p.push_map_hash();
    g.extent_map.clear();
    g.extent_map.reserve(static_cast<size_t>(p.extent_map_size()));
    for (const auto &pe : p.extent_map()) {
        g.extent_map.push_back(ring_extent_from_proto(pe));
    }
    g.volume_wwid = p.volume_wwid();
}

/* ============================================================
 * Conversions: ClientApply / ClientApplyTimed / ClientEcho
 * (proto_codec.go 원본 그대로. commands는 repeated bytes -> vector<vector<uint8_t>>)
 * ============================================================ */

inline void client_apply_request_to_proto(const ClientApplyRequest &g,
                                           rpcproto::ClientApplyRequest *p) {
    commands_to_proto(g.commands, p);
}

inline void client_apply_request_from_proto(const rpcproto::ClientApplyRequest &p,
                                             ClientApplyRequest &g) {
    commands_from_proto(p, g.commands);
}

inline void client_apply_response_to_proto(const ClientApplyResponse &g,
                                            rpcproto::ClientApplyResponse *p) {
    p->set_err(g.error);
    p->set_busy(g.busy);
    p->set_retry_after_ms(g.retry_after_ms);
    p->set_latency_nanos(g.latency_ns);
}

inline void client_apply_response_from_proto(const rpcproto::ClientApplyResponse &p,
                                              ClientApplyResponse &g) {
    g.error = p.err();
    g.busy = p.busy();
    g.retry_after_ms = p.retry_after_ms();
    g.latency_ns = p.latency_nanos();
}

inline void client_apply_timed_request_to_proto(const ClientApplyTimedRequest &g,
                                                 rpcproto::ClientApplyTimedRequest *p) {
    commands_to_proto(g.commands, p);
}

inline void client_apply_timed_request_from_proto(const rpcproto::ClientApplyTimedRequest &p,
                                                   ClientApplyTimedRequest &g) {
    commands_from_proto(p, g.commands);
}

inline void client_apply_timed_response_to_proto(const ClientApplyTimedResponse &g,
                                                  rpcproto::ClientApplyTimedResponse *p) {
    p->set_err(g.error);
    p->set_l_handler_nanos(g.l_handler_ns);
    p->set_l_persist_nanos(g.l_persist_ns);
    p->set_ae_net_nanos(g.ae_net_ns);
    p->set_f_handler_nanos(g.f_handler_ns);
    p->set_repl_net_nanos(g.repl_net_ns);
    p->set_replication_nanos(g.replication_ns);
    p->set_quorum_wait_nanos(g.quorum_wait_ns);
    p->set_total_nanos(g.total_ns);
    p->set_busy(g.busy);
    p->set_retry_after_ms(g.retry_after_ms);
    p->set_storage_read_nanos(g.storage_read_ns);
    p->set_storage_write_nanos(g.storage_write_ns);
    p->set_storage_sync_nanos(g.storage_sync_ns);
    p->set_ae_l_ser_nanos(g.ae_l_ser_ns);
    p->set_ae_l_lock_nanos(g.ae_l_lock_ns);
    p->set_ae_l_enc_nanos(g.ae_l_enc_ns);
    p->set_ae_wire_nanos(g.ae_wire_ns);
    p->set_ae_f_rx_nanos(g.ae_f_rx_ns);
    p->set_ae_f_tx_nanos(g.ae_f_tx_ns);
    p->set_ae_l_rx_nanos(g.ae_l_rx_ns);
    p->set_ae_l_conv_nanos(g.ae_l_conv_ns);
    p->set_ae_l_copy_nanos(g.ae_l_copy_ns);
    p->set_ae_l_fill_nanos(g.ae_l_fill_ns);
    p->set_ae_l_pcopy_nanos(g.ae_l_pcopy_ns);
    p->set_ae_f_copy_nanos(g.ae_f_copy_ns);
    p->set_ae_f_des_nanos(g.ae_f_des_ns);
    p->set_ae_f_pcopy_nanos(g.ae_f_pcopy_ns);
}

inline void client_apply_timed_response_from_proto(const rpcproto::ClientApplyTimedResponse &p,
                                                    ClientApplyTimedResponse &g) {
    g.error = p.err();
    g.l_handler_ns = p.l_handler_nanos();
    g.l_persist_ns = p.l_persist_nanos();
    g.ae_net_ns = p.ae_net_nanos();
    g.f_handler_ns = p.f_handler_nanos();
    g.repl_net_ns = p.repl_net_nanos();
    g.replication_ns = p.replication_nanos();
    g.quorum_wait_ns = p.quorum_wait_nanos();
    g.total_ns = p.total_nanos();
    g.busy = p.busy();
    g.retry_after_ms = p.retry_after_ms();
    g.storage_read_ns = p.storage_read_nanos();
    g.storage_write_ns = p.storage_write_nanos();
    g.storage_sync_ns = p.storage_sync_nanos();
    g.ae_l_ser_ns = p.ae_l_ser_nanos();
    g.ae_l_lock_ns = p.ae_l_lock_nanos();
    g.ae_l_enc_ns = p.ae_l_enc_nanos();
    g.ae_wire_ns = p.ae_wire_nanos();
    g.ae_f_rx_ns = p.ae_f_rx_nanos();
    g.ae_f_tx_ns = p.ae_f_tx_nanos();
    g.ae_l_rx_ns = p.ae_l_rx_nanos();
    g.ae_l_conv_ns = p.ae_l_conv_nanos();
    g.ae_l_copy_ns = p.ae_l_copy_nanos();
    g.ae_l_fill_ns = p.ae_l_fill_nanos();
    g.ae_l_pcopy_ns = p.ae_l_pcopy_nanos();
    g.ae_f_copy_ns = p.ae_f_copy_nanos();
    g.ae_f_des_ns = p.ae_f_des_nanos();
    g.ae_f_pcopy_ns = p.ae_f_pcopy_nanos();
}

inline void client_echo_request_to_proto(const ClientEchoRequest &g,
                                          rpcproto::ClientEchoRequest *p) {
    commands_to_proto(g.commands, p);
}

inline void client_echo_request_from_proto(const rpcproto::ClientEchoRequest &p,
                                            ClientEchoRequest &g) {
    commands_from_proto(p, g.commands);
}

inline void client_echo_response_to_proto(const ClientEchoResponse &g,
                                           rpcproto::ClientEchoResponse *p) {
    p->set_n(g.n);
}

inline void client_echo_response_from_proto(const rpcproto::ClientEchoResponse &p,
                                             ClientEchoResponse &g) {
    g.n = p.n();
}

/* ============================================================
 * Conversions: Client GetCommitIndex / GetHash / GetAEBatchStats (cold)
 * ============================================================ */

/* ClientGetCommitIndexRequest / ClientGetAEBatchStatsRequest는 필드가 없는
 * 빈 메시지다. 그 no-op 변환 함수 4개가 있었으나 호출부가 하나도 없어
 * 삭제했다 -- 서버는 body를 파싱하지 않고 바로 핸들러를 부르고, 클라이언트는
 * 빈 body를 그대로 보낸다. */

inline void client_get_commit_index_response_to_proto(
    const ClientGetCommitIndexResponse &g, rpcproto::ClientGetCommitIndexResponse *p) {
    p->set_commit_index(g.commit_index);
    p->set_err(g.error);
}

inline void client_get_commit_index_response_from_proto(
    const rpcproto::ClientGetCommitIndexResponse &p, ClientGetCommitIndexResponse &g) {
    g.commit_index = p.commit_index();
    g.error = p.err();
}

inline void client_get_hash_request_to_proto(const ClientGetHashRequest &g,
                                              rpcproto::ClientGetHashRequest *p) {
    p->set_at_count(g.at_count);
}

inline void client_get_hash_request_from_proto(const rpcproto::ClientGetHashRequest &p,
                                                ClientGetHashRequest &g) {
    g.at_count = p.at_count();
}

inline void client_get_hash_response_to_proto(const ClientGetHashResponse &g,
                                               rpcproto::ClientGetHashResponse *p) {
    p->set_hash(g.hash);
    p->set_count(g.count);
    p->set_err(g.error);
}

inline void client_get_hash_response_from_proto(const rpcproto::ClientGetHashResponse &p,
                                                 ClientGetHashResponse &g) {
    g.hash = p.hash();
    g.count = p.count();
    g.error = p.err();
}

inline void client_get_ae_batch_stats_response_to_proto(
    const ClientGetAEBatchStatsResponse &g, rpcproto::ClientGetAEBatchStatsResponse *p) {
    p->set_ae_count(g.ae_count);
    p->set_ae_entries(g.ae_entries);
    p->set_err(g.error);
}

inline void client_get_ae_batch_stats_response_from_proto(
    const rpcproto::ClientGetAEBatchStatsResponse &p, ClientGetAEBatchStatsResponse &g) {
    g.ae_count = p.ae_count();
    g.ae_entries = p.ae_entries();
    g.error = p.err();
}

} /* namespace nvmeof_raft */

#endif /* RAFT_PROTO_CONV_HPP */