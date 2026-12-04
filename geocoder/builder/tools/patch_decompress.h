// Decode the transport envelope into scratch before any dataset output is opened.
#pragma once
#include "patch_format.h"

#include <poll.h>
#include <spawn.h>
#include <sys/socket.h>
#include <sys/wait.h>

#ifndef GEOCODER_PATCH_ZSTD_CLI
#define ZSTD_STATIC_LINKING_ONLY
#include <zstd.h>
#endif

inline int (*&decompressed_patch_close())(int) {
    static int (*f)(int) = ::close;
    return f;
}

#ifndef GEOCODER_PATCH_ZSTD_CLI
inline bool decode_patch(SequentialFileReader& src, int fd, const std::string& path) {
    constexpr size_t window = size_t{1} << PATCH_ZSTD_WINDOW_LOG;
    const size_t capacity = ZSTD_estimateDStreamSize(window);
    if (ZSTD_isError(capacity)) return false;
    // Reserve the same maximum history for every frame. Only the pages the
    // decoder uses become resident, including for short and skippable frames.
    std::unique_ptr<char[]> workspace(new char[capacity]);
    auto* decoder = ZSTD_initStaticDStream(workspace.get(), capacity);
    if (!decoder || ZSTD_isError(ZSTD_DCtx_setParameter(decoder, ZSTD_d_windowLogMax, PATCH_ZSTD_WINDOW_LOG))) return false;
    std::array<char, SEQUENTIAL_READ_BUFFER_BYTES> buf;
    size_t remaining = 1;
    uint64_t written = 0;
    src.stream(0, src.size(), [&](const char* p, size_t n) {
        ZSTD_inBuffer in{p, n, 0};
        while (in.pos < in.size) {
            ZSTD_outBuffer out{buf.data(), buf.size(), 0};
            remaining = ZSTD_decompressStream(decoder, &out, &in);
            if (ZSTD_isError(remaining)) throw std::runtime_error(ZSTD_getErrorName(remaining));
            if (out.pos > uint64_t{SIZE_MAX} - written) throw std::runtime_error("Raw patch too large");
            gcs::pwrite_all(fd, buf.data(), out.pos, written, path);
            written += out.pos;
        }
    });
    return remaining == 0;
}
#else
// Give the command streams on stdin and stdout. The parent owns both file
// positions. Poll both directions so a full output pipe cannot block input.
inline bool decode_patch(SequentialFileReader& src, int fd, const std::string& path) {
    int sockets[2];
    if (socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0, sockets) != 0) return false;
    const std::string memory = "--memory=" + std::to_string(size_t{1} << PATCH_ZSTD_WINDOW_LOG);
    const char* argv[] = {"zstd", "-dcq", memory.c_str(), nullptr};
    posix_spawn_file_actions_t actions;
    int err = posix_spawn_file_actions_init(&actions);
    pid_t child;
    if (!err) {
        err = posix_spawn_file_actions_adddup2(&actions, sockets[1], STDIN_FILENO);
        if (!err) err = posix_spawn_file_actions_adddup2(&actions, sockets[1], STDOUT_FILENO);
        if (!err) err = posix_spawn_file_actions_addopen(&actions, STDERR_FILENO, "/dev/null", O_WRONLY, 0);
        if (!err) err = posix_spawnp(&child, "zstd", &actions, nullptr, const_cast<char* const*>(argv), environ);
        posix_spawn_file_actions_destroy(&actions);
    }
    close(sockets[1]);
    if (err) { close(sockets[0]); return false; }

    uint64_t sent = 0, written = 0;
    pollfd socket{sockets[0], POLLIN | POLLOUT, 0};
    std::array<char, SEQUENTIAL_READ_BUFFER_BYTES> buf;
    bool complete = false;
    try {
        for (;;) {
            if (sent == src.size() && (socket.events & POLLOUT)) {
                shutdown(socket.fd, SHUT_WR);
                socket.events = POLLIN;
            }
            if (poll(&socket, 1, -1) < 0) {
                if (errno == EINTR) continue;
                break;
            }
            if (socket.revents & (POLLIN | POLLHUP | POLLERR)) {
                const ssize_t n = recv(socket.fd, buf.data(), buf.size(), 0);
                if (n < 0 && errno == EINTR) continue;
                if (n <= 0) { complete = n == 0 && sent == src.size(); break; }
                if (uint64_t(n) > uint64_t{SIZE_MAX} - written) throw std::runtime_error("Raw patch too large");
                gcs::pwrite_all(fd, buf.data(), n, written, path);
                written += n;
            }
            if (socket.revents & POLLOUT) {
                const size_t k = std::min<uint64_t>(src.size() - sent, buf.size());
                const ssize_t n = send(socket.fd, src.at(sent, k), k, MSG_DONTWAIT | MSG_NOSIGNAL);
                if (n < 0 && (errno == EINTR || errno == EAGAIN)) continue;
                if (n <= 0) break;
                sent += n;
            }
        }
    } catch (const std::exception& e) {
        std::cerr << e.what() << std::endl;
    }
    close(socket.fd);
    int status;
    while (waitpid(child, &status, 0) < 0) if (errno != EINTR) return false;
    return complete && WIFEXITED(status) && WEXITSTATUS(status) == 0;
}
#endif

inline bool decompress_to_file(const std::string& src, const std::string& dst) {
    SequentialFileReader input(SequentialFileReader::RAW, src);
    if (!input.is_open() || !input.size()) return false;
    const int fd = open(dst.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    if (fd < 0) return false;
    bool ok = false;
    try {
        ok = decode_patch(input, fd, dst);
    } catch (const std::exception& e) {
        std::cerr << e.what() << std::endl;
    }
    if (decompressed_patch_close()(fd) != 0) {
        std::cerr << "Cannot close " << dst << ": " << strerror(errno) << std::endl;
        ok = false;
    }
    return ok;
}
