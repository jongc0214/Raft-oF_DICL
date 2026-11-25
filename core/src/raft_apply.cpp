/* ============================================================
 * raft_apply.cpp -- 클라이언트 진입점 (raft.go의 Apply/ApplyTimed 대응)
 *
 * 이 파일이 없어서 지금까지 "리더 로그에 엔트리를 넣는 경로"가 아예
 * 비어 있었다. 나머지 조각(persist_circular, append_entries,
 * advance_commit_index, apply_pending)은 전부 구현돼 있었고, 그것들을
 * 순서대로 엮는 것이 Apply의 일이다:
 *
 *   Lock A ---------------------------------------------------------
 *     리더 확인 -> 링 여유 확인(can_write_all, 없으면 ring_not_full 대기)
 *     -> Entry 생성/log push_back/tail_log_index 전진
 *     -> persist_circular(true, n)  [O_DIRECT 쓰기 + fdatasync,
 *                                    log_slot_map에 슬롯 기록]
 *   unlock ---------------------------------------------------------
 *     append_entries(sink)  -> 팔로워마다 스레드, PBA 메타만 전송
 *     마지막 엔트리의 committed 신호 대기 (advance_commit_index가 signal)
 *     -> apply_pending이 상태머신에 반영하고 result_sink 호출
 *
 * ApplyTimings의 항등식은 raft_timings.h 주석 그대로 따른다:
 *   Total ~= LHandler + LPersist + AENet + FHandler + ReplNet
 *            + StorageIO + QuorumWait
 * ============================================================ */
#include "raft_server.h"
#include "raft_constants.h"
#include "raft_basics.h"

#include <chrono>
#include <algorithm>
#include <atomic>
#include <cstdio>

namespace nvmeof_raft {

namespace {
/* 원본 backpressure: "reject early with a retry-after instead of
 * blocking the caller indefinitely in Apply()" */
constexpr int kBusyRetryAfterMs = 5;

/* 링이 꽉 찼을 때 ring_not_full을 기다리는 상한.
 * 무한 대기하면 리더가 강등돼도 클라이언트가 영원히 매달리므로,
 * 타임아웃 후 busy로 돌려보낸다. */
constexpr int kRingWaitMs = 200;

/* 동기 apply 가 완료를 기다릴 때 리더 상실·종료를 확인하는 주기 (예전 커밋 신호 대기와 같은 값).
 * 평소에는 완료 알림 한 번에 깨어나고, 이 주기는 리더를 잃었을 때만 돈다. */
constexpr int kCommitPollMs = 20;

/* persist 워커가 마지막 묶음을 처리한 뒤 잠들기 전에 다음 알림을 스핀으로 기다리는 시간.
 * apply 워커(kApplySpinUs)와 같은 근거, 같은 값: 부하 중에는 잠들지 않아 폴러 -> persist 워커
 * 넘김에 cv 깨어남 지연이 붙지 않는다. 한가하면 잠든다. */
constexpr int kPersistSpinUs = 1000;

int64_t ns_since_epoch(clock_type::time_point t) {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(t.time_since_epoch()).count();
}

} /* anonymous namespace */

/* 요청 하나 (그룹 커밋 단위). 힙(shared_ptr)에 둔다: 큐, 엔트리의 result_sink, 진행 중 목록이
 * 이 객체를 잡는다. 동기 요청은 요청 스레드가 기다리고(done 없음), 비동기 요청(폴러)은 아무도
 * 기다리지 않고 완료 시 done 이 응답을 보낸다. */
struct GcReq {
    std::vector<std::vector<uint8_t>> commands;   // 대표가 엔트리로 옮긴다
    Server::ApplyDone done;                       // 비동기 요청만. gc_finish 가 한 번 부른다
    bool timed = false;
    clock_type::time_point t_enter{};
    std::shared_ptr<ReplSink> sink;               // timed 요청만 (묶음 맨 앞 요청의 것을 쓴다)
    int64_t nvme_ns = 0;                          // 대표가 채움 (묶음의 persist 시간)
    clock_type::time_point t_repl{};              // 대표가 채움 (묶음의 AE 발사 시각)
    int64_t fsync_end_ns = 0;                     // 대표가 채움 (묶음의 late fdatasync 끝, epoch ns)
    std::string error;                            // commit_batch_locked 실패 (묶음 전원 같은 값)
    bool busy = false;

    /* 완료 조건 2개: (1) 마지막 엔트리의 apply 결과 (apply 워커, result_sink)
     *               (2) 묶음의 리더 로그 fdatasync (대표).
     * 둘째를 채운 쪽이 gc_finish 를 부른다. 실패·리더 상실은 셈 없이 바로 끝낸다. */
    std::atomic<int> remaining{2};
    std::atomic<bool> finished{false};
    std::mutex res_mu;
    ApplyResult applied;                          // result_sink 가 채운다

    /* 동기 요청 스레드의 대기 (m 으로 보호): 대표 지명 또는 완료 */
    std::mutex m;
    std::condition_variable cv;
    bool become_rep = false;
    bool completed = false;
    ApplyResult out;                              // gc_finish 가 채운다
    bool out_busy = false;
    ApplyTimings out_t{};
};

/* 요청을 끝낸다 (정확히 한 번). s.mu 없이 부른다. err 가 있으면 그것이 결과다.
 * 비동기 요청은 done 을 부르고, 동기 요청은 기다리는 스레드를 깨운다. */
static void gc_finish(Server *s, const std::shared_ptr<GcReq> &r, const std::string *err) {
    if (r->finished.exchange(true)) {
        return;
    }
    {
        std::lock_guard<std::mutex> g(s->inflight_mu);
        s->inflight_applies.erase(r.get());
    }
    ApplyResult out;
    bool busy = false;
    if (err != nullptr) {
        out.error = *err;
    } else if (!r->error.empty()) {
        out.error = r->error;
        busy = r->busy;
    } else {
        std::lock_guard<std::mutex> g(r->res_mu);
        out = r->applied;
    }

    /* apply_timed 분해 -- **c=1 측정 전제**: 요청 하나가 곧 묶음이라 sink 에 이 요청의 AE 표본이
     * 쌓이고, 커밋 시각(prof.last_commit_ns)도 이 요청의 것이다. c>1 은 근사. */
    ApplyTimings t{};
#if RAFT_TIMING
    if (r->timed && r->sink != nullptr && out.error.empty()) {
        ApplyWalls walls;
        walls.nvme_ns = r->nvme_ns;
        walls.pre_repl_ns = ns_since_epoch(r->t_repl) - ns_since_epoch(r->t_enter);
        const int64_t commit_ns = s->prof.last_commit_ns.load();
        walls.replicate_ns = commit_ns - ns_since_epoch(r->t_repl);
        walls.sync_tail_ns = timings_clamp0(r->fsync_end_ns - commit_ns);
        walls.t_repl_ns = ns_since_epoch(r->t_repl);
        derive_apply_timings(walls, r->sink.get(), s->prof, t);
    }
#endif
    t.total_ns = ns_since_epoch(clock_type::now()) - ns_since_epoch(r->t_enter);

    if (r->done) {
        r->done(out, busy, r->timed ? &t : nullptr);
    }
    {
        std::lock_guard<std::mutex> g(r->m);
        r->out = std::move(out);
        r->out_busy = busy;
        r->out_t = t;
        r->completed = true;
    }
    r->cv.notify_one();
}

/* 완료 조건 하나를 채운다. 마지막이면 끝낸다. */
static void gc_complete_one(Server *s, const std::shared_ptr<GcReq> &r) {
    if (r->remaining.fetch_sub(1) == 1) {
        gc_finish(s, r, nullptr);
    }
}

static void commit_batch_locked(Server *s, std::unique_lock<std::mutex> &lk, 
                                std::vector<std::shared_ptr<GcReq>> &batch,
                                const std::shared_ptr<ReplSink> &sink) {
    auto fail = [&](const std::string &err, bool busy) {
        for (auto &r : batch) {
            r->error = err;
            r->busy = busy;
            // r->done = true;
        }
    };

    if (s->raft.state != ServerState::Leader) {
        fail("not leader", false);
        return;
    }

    if (batch.size() > 1) {
        std::vector<size_t> sizes;
        for (auto &r : batch) {
            for (const auto &c : r->commands) { sizes.push_back(c.size()); }
        }
        if (!s->can_write_sizes(sizes)) {
            {
                std::lock_guard<std::mutex> gcl(s->gc_mu);
                for (size_t i = batch.size(); i-- > 1; ) {
                    s->gc_queue.push_front(batch[i]);
                }
            }
            batch.resize(1);
        }
    }

    const auto &cmds0 = batch[0]->commands;
    if (!s->can_write_all(cmds0)) {
        bool ok  = s->ring_not_full.wait_for(
            lk, std::chrono::milliseconds(kRingWaitMs),
            [&]() { return s->done.load() || 
                           s->raft.state != ServerState::Leader ||
                           s->can_write_all(cmds0); 
            }
        );

        if (!ok || s->done.load()) { 
            fail("ring buffer full", true);
            return;
        }

        if (s->raft.state != ServerState::Leader) {
            fail("not leader", false);
            return;
        }
    }

    const uint64_t saved_tail_log_index = s->ring.tail_log_index;
    const uint64_t saved_tail_slot = s->ring.tail_slot;

    size_t total_n = 0;
    for (auto &r : batch) {
        auto &cmds = r->commands;
        const size_t n = cmds.size();
        for (size_t i = 0; i < n; i++) {
            Entry e;
            e.term = s->raft.current_term;
            e.command = std::move(cmds[i]);
            bool is_last = (i + 1 == n);
            /* apply 워커가 s.mu 밖에서 부른다 (apply_pending 의 SinkFlusher). 엔트리는 순서대로
             * apply 되므로 마지막 엔트리 결과가 오면 이 요청의 엔트리는 모두 apply 된 것이다. */
            e.result_sink = [s, r, is_last](ApplyResult res) {
                {
                    std::lock_guard<std::mutex> g(r->res_mu);
                    if (!res.error.empty() && r->applied.error.empty()) {
                        r->applied.error = res.error;
                    }
                    if (is_last) {
                        r->applied.result = std::move(res.result);
                    }
                }
                if (is_last) {
                    gc_complete_one(s, r);   /* 완료 조건 (1) */
                }
            };
            s->raft.log.push_back(std::move(e));
            s->ring.tail_log_index++;
        }
        total_n += n;
    }

    // int64_t nvme_ns = 0;
    // try {
    //     nvme_ns = s->persist_circular(true, static_cast<int>(total_n));
    // } catch (const std::exception &e) {
    //     for (size_t i = 0; i < total_n && s->raft.log.size() > 1; i++) {
    //         s->raft.log.pop_back();
    //         s->ring.tail_log_index--;
    //     }
    //     s->ring.tail_slot = saved_tail_slot;                        // 보강: 복원
    //     for (uint64_t idx = saved_tail_log_index;
    //         idx < saved_tail_log_index + total_n; idx++) {
    //         s->ring.log_slot_map.erase(idx);                         // 보강: 낡은 기록 삭제
    //     }
    //     fail(std::string("persist failed: ") + e.what(), false);
    //     return;
    // }
    /* persist 실패 시 이번 묶음의 엔트리를 로그/링에서 되돌린다 (persist가 mu 안이든 밖이든 같다.
     * I/O 중에는 persist_inflight 덕에 다른 경로가 로그 끝을 바꾸지 못하므로 맨 끝 total_n개가 이번 묶음이다) */
    auto rollback = [&]() {
        for (size_t i = 0; i < total_n && s->raft.log.size() > 1; i++) {
            s->raft.log.pop_back();
            s->ring.tail_log_index--;
        }
        s->ring.tail_slot = saved_tail_slot;                        // 보강: 복원
        for (uint64_t idx = saved_tail_log_index;
            idx < saved_tail_log_index + total_n; idx++) {
            s->ring.log_slot_map.erase(idx);                         // 보강: 낡은 기록 삭제
        }
        /* [Push Integration] push 모드: 이 엔트리들의 push job 은 이미 맡겼을 수 있다.
         * push 구간을 비우고 세대 번호를 올려, 늦게 끝난 job 이 되돌린 엔트리(같은 인덱스에
         * 곧 다른 명령이 들어온다)를 "끝났다"고 적지 못하게 한다. job 이 쓴 바이트는
         * 팔로워의 tail 밖 슬롯이라 무해하다. */
        for (size_t i = 0; i < s->raft.cluster.size(); i++) {
            s->reset_push_range(static_cast<int>(i));
        }
    };

    int64_t nvme_ns = 0;
    if (!s->persist_needs_header()) {
        /* [B'] 빠른 경로: 슬롯 할당과 인코딩은 mu 안, 디스크 I/O(pwrite + fdatasync)는 mu 밖.
         * persist_inflight가 true인 동안 AE 빌더와 리더 자신의 match는 durable_floor까지만 본다. */
        std::string io_err;
        Server::PersistPlan plan;
        s->persist_inflight = true;
        s->ring.durable_floor = saved_tail_log_index - 1;
        try {
            plan = s->persist_prepare_locked(static_cast<int>(total_n), sink);
        } catch (const std::exception &e) {
            io_err = e.what();
        }
        if (io_err.empty()) {
            lk.unlock();
            try {
                nvme_ns = s->persist_io(plan);
            } catch (const std::exception &e) {
                io_err = e.what();
            }
            lk.lock();
        }
        s->persist_inflight = false;
        s->persist_cv.notify_all();
        if (!io_err.empty()) {
            rollback();
            fail(std::string("persist failed: ") + io_err, false);
            return;
        }
    } else {
        /* 헤더 쓰기가 필요한 호출(term/vote 변경 후 첫 묶음 등)은 기존처럼 mu 안에서 동기 처리한다 */
        try {
            nvme_ns = s->persist_circular(true, static_cast<int>(total_n), sink);
        } catch (const std::exception &e) {
            rollback();
            fail(std::string("persist failed: ") + e.what(), false);
            return;
        }
    }

    for (auto &r : batch) {
        r->nvme_ns = nvme_ns;
    }
}

/* (a) 다음 대표 지명. persist 직후, 반드시 mu를 놓은 뒤에 호출한다 -- 다음 묶음이
 * 이 묶음의 AE·fdatasync 와 겹쳐 바로 시작된다.
 * 대표 권한(gc_has_rep)은 큐가 비어 있지 않으면 true로 유지한 채 큐 맨 앞 요청에게 넘기고,
 * 비어 있으면 false로 푼다. 두 판단은 gc_mu 안에서 이뤄져 새 요청의 선출과 틈이 생기지 않는다. */
/* persist 워커를 깨운다 (raft_state.h persist_notify_*) */
static void wake_persist_worker(Server *s) {
    {
        std::lock_guard<std::mutex> g(s->workers.persist_notify_mu);
        s->workers.persist_notify_pending = true;
    }
    s->workers.persist_notify_cv.notify_one();
}

static void gc_pass_rep(Server *s) {
    std::shared_ptr<GcReq> next;
    bool wake_persist = false;
    {
        std::lock_guard<std::mutex> gcl(s->gc_mu);
        if (!s->gc_queue.empty() && !s->gc_queue.front()->done) {
            next = s->gc_queue.front();
        } else {
            /* 큐가 비었거나 맨 앞이 비동기 요청(기다리는 스레드가 없다)이면 대표 권한을 놓는다.
             * 비동기 요청이 남아 있으면 persist 워커가 가져가도록 깨운다. */
            s->gc_has_rep = false;
            wake_persist = !s->gc_queue.empty();
        }
    }
    if (wake_persist) {
        wake_persist_worker(s);
    }
    if (next != nullptr) {
        std::lock_guard<std::mutex> g(next->m);
        next->become_rep = true;
        next->cv.notify_one();
    }
}

/* 대표가 묶음 하나를 처리한다: 모으기 -> persist (commit_batch_locked) -> 다음 대표 지명 ->
 * AE 트리거 1번 -> 리더 로그 fdatasync 1번. head 는 이 묶음의 맨 앞 요청이다 (동기 대표는
 * 자기 요청, 폴러는 큐 맨 앞). 구성원을 따로 깨우지 않는다 -- 각 요청은 완료 조건이 다 차면
 * gc_finish 가 끝낸다. 호출자는 gc_has_rep(대표 권한)를 쥐고 있어야 한다. */
static void gc_run_batch(Server *s, const std::shared_ptr<GcReq> &head) {
    std::vector<std::shared_ptr<GcReq>> batch;
    batch.push_back(head);
    {
        std::lock_guard<std::mutex> gcl(s->gc_mu);
        auto it = std::find(s->gc_queue.begin(), s->gc_queue.end(), head);
        if (it != s->gc_queue.end()) {
            s->gc_queue.erase(it);
        }

        auto bytes_of = [](const GcReq &r) {
            size_t b = 0;
            for (const auto &c : r.commands) {
                b += c.size();
            }
            return b;
        };

        size_t bytes = bytes_of(*head);
        while (!s->gc_queue.empty() && batch.size() < s->gc_max_reqs) {
            std::shared_ptr<GcReq> nx = s->gc_queue.front();
            size_t nb = bytes_of(*nx);
            if (bytes + nb > s->gc_max_bytes) {
                break;
            }
            batch.push_back(nx);
            bytes += nb;
            s->gc_queue.pop_front();
        }
    }

    /* 분해 표본은 묶음 맨 앞 요청의 sink 에만 쌓인다 (c=1 측정에서는 요청 하나가 곧 묶음이다) */
    const std::shared_ptr<ReplSink> sink = head->sink;

    /* ---- Lock A: persist ---- */
    {
        std::unique_lock<std::mutex> lk(s->mu);
        try {
            commit_batch_locked(s, lk, batch, sink);
        } catch (const std::exception &e) {
            for (auto &r : batch) {
                if (r->error.empty()) {
                    r->error = std::string("internal error: ") + e.what();
                }
            }
        }
        /* [Push Integration] push 대기의 기준점. mu 를 놓기 **전에** 남긴다. push 가 이
         * 시각 전에 끝났으면 대기는 0 이다. */
#if RAFT_TIMING
        if (sink != nullptr) {
            sink->set_repl_start(clock_type::now());
        }
#endif
    }
    gc_pass_rep(s);   /* 다음 묶음은 이 묶음의 AE·fdatasync 와 겹쳐 시작될 수 있다 */

    /* commit_batch_locked 의 실패(fail())는 묶음 전원에게 같은 오류를 넣는다 */
    if (!head->error.empty()) {
        for (auto &r : batch) {
            gc_finish(s, r, nullptr);
        }
        return;
    }
    {
        std::lock_guard<std::mutex> g(s->inflight_mu);
        for (auto &r : batch) {
            s->inflight_applies.emplace(r.get(), r);
        }
    }
    const auto t_repl = clock_type::now();
    for (auto &r : batch) {
        r->t_repl = t_repl;
    }

    /* ---- 복제: AE 트리거는 묶음당 한 번 ---- */
    std::string err;
    try {
        s->append_entries(sink);   /* shared_ptr 복사가 워커에게 전달된다 */
    } catch (const std::exception &e) {
        err = std::string("append_entries: ") + e.what();
    }
    /* 리더 로그 flush 는 AE 뒤 (late sync, 6bf3b1c), 묶음당 한 번 */
    if (err.empty()) {
        try {
            s->io.cached_fd->fdatasync();
#if RAFT_TIMING
            const int64_t fs_end = ns_since_epoch(clock_type::now());
            for (auto &r : batch) {
                r->fsync_end_ns = fs_end;
            }
#endif
        } catch (const std::exception &e) {
            err = std::string("leader fdatasync failed: ") + e.what();
        }
    }
    for (auto &r : batch) {
        if (err.empty()) {
            gc_complete_one(s, r);   /* 완료 조건 (2) */
        } else {
            gc_finish(s, r, &err);
        }
    }
}

static std::shared_ptr<GcReq> gc_new_req(Server *s, std::vector<std::vector<uint8_t>> &&commands,
                                         bool timed) {
    auto r = std::make_shared<GcReq>();
    r->t_enter = clock_type::now();
    r->commands = std::move(commands);
    r->timed = timed;
    /* [수정-7] ReplSink는 반드시 힙에 둔다 (스택에 두면 AE 워커가 죽은 프레임을 건드린다)
     * -- DECISIONS.md D7. timed 경로에서만, RAFT_TIMING=1 일 때만 할당한다. */
#if RAFT_TIMING
    if (timed) {
        r->sink = std::make_shared<ReplSink>(s->raft.cluster.size() - 1);
    }
#else
    (void)s;
#endif
    return r;
}

/* ============================================================
 * apply_internal: 동기 apply / apply_timed (TCP 연결 스레드, 승격된 RDMA 연결).
 *
 * 요청 스레드는 완료(apply 결과 + 묶음 fdatasync)에 한 번 깨어난다. 큐 맨 앞에서 대표로
 * 지명되면 묶음 하나를 처리한 뒤 같은 방식으로 기다린다. 대표 지명은 아직 묶음에 안 든
 * 요청에게만 가므로 한 스레드가 묶음을 처리하는 것은 최대 한 번이다.
 * 분해(timings)는 c=1 측정 전제 (gc_finish 주석).
 * ============================================================ */
static ApplyResult apply_internal(Server *s,
                                   std::vector<std::vector<uint8_t>> &commands,
                                   ApplyTimings *timings,
                                   bool *out_busy) {
    if (out_busy != nullptr) {
        *out_busy = false;
    }
    if (commands.empty()) {
        return ApplyResult{};   /* 빈 요청은 성공 처리 (원본과 동일) */
    }

    auto req = gc_new_req(s, std::move(commands), timings != nullptr);

    // [Group Commit]
    bool is_rep = false;
    {
        std::lock_guard<std::mutex> gcl(s->gc_mu);
        s->gc_queue.push_back(req);
        if (!s->gc_has_rep) {
            s->gc_has_rep = true;
            is_rep = true;
        }
    }

    for (;;) {
        if (is_rep) {
            is_rep = false;
            gc_run_batch(s, req);
        }
        std::unique_lock<std::mutex> w(req->m);
        req->cv.wait_for(w, std::chrono::milliseconds(kCommitPollMs),
                         [&] { return req->completed || req->become_rep; });
        if (req->completed) {
            break;
        }
        if (req->become_rep) {
            req->become_rep = false;
            is_rep = true;
            continue;
        }
        w.unlock();   /* 아래는 락 없이 (is_leader 가 s->mu 를 잡는다) */
        if (s->done.load()) {
            static const std::string kShutdown = "server shutting down";
            gc_finish(s, req, &kShutdown);
        } else if (!s->is_leader()) {
            static const std::string kLost = "leadership lost before commit";
            gc_finish(s, req, &kLost);
        }
    }
    // [Group Commit]

    std::lock_guard<std::mutex> g(req->m);
    if (out_busy != nullptr && req->out_busy) {
        *out_busy = true;
    }
    if (timings != nullptr) {
        *timings = req->out_t;   /* total_ns 는 apply_timed 가 다시 채운다 */
    }
    return req->out;
}

/* ============================================================
 * 비동기 apply (RDMA 폴러). 선언부 주석은 raft_server.h.
 * ============================================================ */
void Server::apply_submit(std::vector<std::vector<uint8_t>> &&commands, bool timed, ApplyDone done) {
    auto req = gc_new_req(this, std::move(commands), timed);
    req->done = std::move(done);
    if (req->commands.empty()) {   /* 빈 요청은 성공 처리 (동기와 같다) */
        gc_finish(this, req, nullptr);
        return;
    }
    {
        std::lock_guard<std::mutex> gcl(gc_mu);
        gc_queue.push_back(std::move(req));
    }
    gc_submitted.store(true, std::memory_order_release);   /* 바퀴 끝 apply_kick 이 persist 워커를 깨운다 */
}

void Server::apply_kick() {
    if (gc_submitted.exchange(false, std::memory_order_acq_rel)) {
        wake_persist_worker(this);
    }
}

/* persist 워커: 큐에 요청이 있고 대표가 없으면 대표 권한을 잡고 묶음을 처리한다
 * (gc_run_batch: pwrite -> AE -> fdatasync, 이 순서가 이 스레드 안에서 지켜진다). 처리하는 동안
 * 폴러가 받은 요청은 큐에 쌓여 다음 묶음이 된다. 동기 대표(TCP 연결 스레드)가 권한을 쥐고
 * 있으면 그 대표가 처리하고, 권한을 놓을 때 비동기 요청이 남았으면 이 워커를 깨운다. */
void Server::persist_worker_loop() {
    auto spin_until = clock_type::time_point{};
    while (true) {
        while (!workers.persist_notify_pending.load(std::memory_order_acquire) && !done.load() &&
               clock_type::now() < spin_until) {
            __builtin_ia32_pause();   /* SMT 형제 스레드에 발행 슬롯을 양보 */
        }
        {
            std::unique_lock<std::mutex> lk(workers.persist_notify_mu);
            workers.persist_notify_cv.wait_for(lk, std::chrono::milliseconds(50),
                [this]() { return workers.persist_notify_pending || done.load(); });
            workers.persist_notify_pending = false;
        }
        if (done.load()) {
            return;
        }
        bool worked = false;
        for (;;) {
            std::shared_ptr<GcReq> head;
            {
                std::lock_guard<std::mutex> gcl(gc_mu);
                if (gc_has_rep || gc_queue.empty()) {
                    break;
                }
                gc_has_rep = true;
                head = gc_queue.front();
            }
            gc_run_batch(this, head);
            worked = true;
        }
        if (worked) {
            spin_until = clock_type::now() + std::chrono::microseconds(kPersistSpinUs);
        }
    }
}

void Server::fail_inflight_applies(const std::string &err) {
    std::vector<std::shared_ptr<GcReq>> v;
    {
        std::lock_guard<std::mutex> g(inflight_mu);
        if (inflight_applies.empty()) {
            return;
        }
        for (auto &kv : inflight_applies) {
            v.push_back(kv.second);
        }
    }
    for (auto &r : v) {
        gc_finish(this, r, &err);
    }
}

ApplyResult Server::apply(const std::vector<std::vector<uint8_t>> &commands, bool *out_busy) {
    std::vector<std::vector<uint8_t>> own(commands);
    return apply_internal(this, own, nullptr, out_busy);
}
ApplyResult Server::apply(std::vector<std::vector<uint8_t>> &&commands, bool *out_busy) {
    return apply_internal(this, commands, nullptr, out_busy);
}

ApplyResult Server::apply_timed(const std::vector<std::vector<uint8_t>> &commands,
                                 ApplyTimings *out_timings, bool *out_busy) {
    std::vector<std::vector<uint8_t>> own(commands);
    ApplyTimings local;
    ApplyTimings *target = (out_timings != nullptr) ? out_timings : &local;
    auto t0 = clock_type::now();
    ApplyResult r = apply_internal(this, own, target, out_busy);
    target->total_ns = elapsed_ns(t0);
    return r;
}

ApplyResult Server::apply_timed(std::vector<std::vector<uint8_t>> &&commands,
                                 ApplyTimings *out_timings, bool *out_busy) {
    ApplyTimings local;
    ApplyTimings *target = (out_timings != nullptr) ? out_timings : &local;
    auto t0 = clock_type::now();
    ApplyResult r = apply_internal(this, commands, target, out_busy);
    target->total_ns = elapsed_ns(t0);
    return r;
}

/* busy 응답에 붙일 retry-after (net/ 쪽 RPC 핸들러가 사용) */
int apply_busy_retry_after_ms() { return kBusyRetryAfterMs; }

} /* namespace nvmeof_raft */
