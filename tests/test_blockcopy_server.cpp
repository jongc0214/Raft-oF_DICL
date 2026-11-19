/* ============================================================
 * BlockCopyServer WritePBABatch 단위 테스트
 *
 * 임시 파일 두 개를 src/dst 장치로 주고, dst에 들어간 바이트와 응답의
 * 시간 필드를 확인한다.
 * ============================================================ */
#include "third_party/doctest.h"

#include "raft_blockcopy_server.h"

#include <cstdlib>
#include <string>
#include <vector>

#include <fcntl.h>
#include <unistd.h>

using namespace nvmeof_raft::blockcopy;

namespace {

constexpr size_t kBytes = 64 * 1024;

std::string temp_dir() {
    const char *dir = std::getenv("TMPDIR");
    return dir != nullptr ? dir : "/tmp";
}

/* 이름 있는 임시 파일을 fill로 채운다. 반환: 경로 (호출자가 unlink) */
std::string make_file(unsigned char fill) {
    std::string path = temp_dir() + "/raft_bc_XXXXXX";
    std::vector<char> buf(path.begin(), path.end());
    buf.push_back('\0');
    int fd = ::mkstemp(buf.data());
    REQUIRE(fd >= 0);
    std::vector<unsigned char> data(kBytes, fill);
    REQUIRE(::pwrite(fd, data.data(), data.size(), 0) == static_cast<ssize_t>(data.size()));
    ::close(fd);
    return std::string(buf.data());
}

int open_rw(const std::string &path) {
    int fd = ::open(path.c_str(), O_RDWR);
    REQUIRE(fd >= 0);
    return fd;
}

std::vector<unsigned char> read_all(const std::string &path) {
    std::vector<unsigned char> out(kBytes, 0);
    int fd = ::open(path.c_str(), O_RDONLY);
    REQUIRE(fd >= 0);
    REQUIRE(::pread(fd, out.data(), out.size(), 0) == static_cast<ssize_t>(out.size()));
    ::close(fd);
    return out;
}

WritePBABatchReq one_chunk_req(uint64_t nbytes) {
    WritePBABatchReq req;
    req.pba_srcs = {4096};
    req.pba_dsts = {8192};
    req.nbytes = {nbytes};
    req.src_dev = 0;
    req.dst_dev = 1;
    return req;
}

}  /* namespace */

TEST_CASE("WritePBABatch: fdatasync 시간을 따로 돌려주고 배치 wall 안에 든다") {
    std::string src = make_file(0xAA);
    std::string dst = make_file(0xEE);
    {
        BlockCopyServer server({open_rw(src), open_rw(dst)}, {src, dst});
        WritePBABatchRsp rsp = server.handle_write_pba_batch(one_chunk_req(4096));
        REQUIRE(rsp.error.empty());
#if RAFT_TIMING   /* 끈 빌드에서는 *_nanos 가 전부 0이다 */
        CHECK(rsp.sync_nanos > 0);
#endif
        CHECK(rsp.read_nanos + rsp.write_nanos + rsp.sync_nanos <= rsp.copy_nanos);
    }
    ::unlink(src.c_str());
    ::unlink(dst.c_str());
}

TEST_CASE("WritePBABatch: src 범위를 dst 범위로 복사하고 나머지는 건드리지 않는다") {
    std::string src = make_file(0xAA);
    std::string dst = make_file(0xEE);
    {
        BlockCopyServer server({open_rw(src), open_rw(dst)}, {src, dst});
        WritePBABatchRsp rsp = server.handle_write_pba_batch(one_chunk_req(4096));
        REQUIRE(rsp.error.empty());
    }
    std::vector<unsigned char> got = read_all(dst);
    CHECK(got[8192] == 0xAA);
    CHECK(got[8192 + 4095] == 0xAA);
    CHECK(got[8191] == 0xEE);
    CHECK(got[8192 + 4096] == 0xEE);
    ::unlink(src.c_str());
    ::unlink(dst.c_str());
}

TEST_CASE("WritePBABatch: src 장치 번호가 범위 밖이면 에러") {
    std::string a = make_file(0x01);
    BlockCopyServer server({open_rw(a)}, {a});
    WritePBABatchReq req = one_chunk_req(4096);
    req.dst_dev = 0;
    req.src_dev = 3;
    CHECK_FALSE(server.handle_write_pba_batch(req).error.empty());
    ::unlink(a.c_str());
}
