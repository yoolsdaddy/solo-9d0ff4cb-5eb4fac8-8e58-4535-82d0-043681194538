/*
 * report_writer.c - the local Linux ELF sample used by the pipe inspector.
 *
 * It represents the spectrometer export program.  It:
 *   1. writes exactly one status line ("B07 OK\n") into the write end of a
 *      pipe whose descriptor was handed to it by the harness (--pipe-fd N),
 *   2. connects to the helper's Unix domain socket (--socket PATH),
 *   3. passes that same pipe write descriptor to the helper with SCM_RIGHTS,
 *   4. closes its own copy of the write end and exits.
 *
 * After step 4 the process is gone, but the write end still exists inside the
 * helper's socket receive queue: it is "in flight" until the helper actually
 * receives it.  The pipe therefore stays open and its reader keeps waiting
 * for EOF.
 *
 * Options:
 *   --pipe-fd N       write end of the pipe (required)
 *   --socket PATH     Unix domain socket of the helper (required for handover)
 *   --line TEXT       line to write (default "B07 OK\n"; newline appended)
 *   --no-handover     keep the descriptor in this process and sleep instead
 *                     of passing it (useful for comparison)
 *
 * Exit status 0 means: line written and descriptor handed over (or, with
 * --no-handover, line written).
 */
#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <signal.h>
#include <stddef.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <sys/un.h>
#include <unistd.h>

#ifndef MSG_NOSIGNAL
#define MSG_NOSIGNAL 0
#endif

static int parse_int(const char *s, int *out)
{
    char *end = NULL;
    long v = strtol(s, &end, 10);
    if (!s[0] || !end || *end || v < 0 || v > 1 << 20)
        return -1;
    *out = (int)v;
    return 0;
}

static int write_all(int fd, const char *buf, size_t len)
{
    size_t off = 0;
    while (off < len) {
        ssize_t n = write(fd, buf + off, len - off);
        if (n < 0) {
            if (errno == EINTR)
                continue;
            return -1;
        }
        if (n == 0)
            return -1;
        off += (size_t)n;
    }
    return 0;
}

static int connect_retry(const char *path)
{
    for (int i = 0; i < 300; i++) {
        int s = socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0);
        if (s < 0)
            return -1;
        struct sockaddr_un sa;
        memset(&sa, 0, sizeof(sa));
        sa.sun_family = AF_UNIX;
        if (strlen(path) >= sizeof(sa.sun_path)) {
            close(s);
            errno = ENAMETOOLONG;
            return -1;
        }
        strcpy(sa.sun_path, path);
        if (connect(s, (struct sockaddr *)&sa, sizeof(sa)) == 0)
            return s;
        int saved = errno;
        close(s);
        if (saved != ENOENT && saved != ECONNREFUSED) {
            errno = saved;
            return -1;
        }
        usleep(10000);
    }
    errno = ECONNREFUSED;
    return -1;
}

int main(int argc, char **argv)
{
    int pipe_fd = -1;
    const char *sock_path = NULL;
    const char *line = "B07 OK";
    int handover = 1;

    for (int i = 1; i < argc; i++) {
        if (!strcmp(argv[i], "--pipe-fd") && i + 1 < argc) {
            if (parse_int(argv[++i], &pipe_fd) != 0) {
                fprintf(stderr, "report-writer: bad --pipe-fd\n");
                return 2;
            }
        } else if (!strcmp(argv[i], "--socket") && i + 1 < argc) {
            sock_path = argv[++i];
        } else if (!strcmp(argv[i], "--line") && i + 1 < argc) {
            line = argv[++i];
        } else if (!strcmp(argv[i], "--no-handover")) {
            handover = 0;
        } else if (!strcmp(argv[i], "--help") || !strcmp(argv[i], "-h")) {
            fprintf(stderr,
                    "usage: %s --pipe-fd N --socket PATH [--line TEXT]"
                    " [--no-handover]\n", argv[0]);
            return 0;
        } else {
            fprintf(stderr, "report-writer: unknown argument %s\n", argv[i]);
            return 2;
        }
    }

    if (pipe_fd < 0) {
        fprintf(stderr, "report-writer: --pipe-fd is required\n");
        return 2;
    }
    if (handover && !sock_path) {
        fprintf(stderr, "report-writer: --socket is required unless"
                        " --no-handover\n");
        return 2;
    }

    signal(SIGPIPE, SIG_IGN);

    size_t line_len = strlen(line);
    char *buf = malloc(line_len + 2);
    if (!buf)
        return 2;
    memcpy(buf, line, line_len);
    if (line_len == 0 || buf[line_len - 1] != '\n')
        buf[line_len++] = '\n';
    buf[line_len] = '\0';

    if (write_all(pipe_fd, buf, line_len) != 0) {
        fprintf(stderr, "report-writer: write to pipe fd %d failed: %s\n",
                pipe_fd, strerror(errno));
        return 1;
    }
    fprintf(stderr,
            "report-writer: wrote %zu bytes to pipe fd %d (\"B07 OK\" line)\n",
            line_len, pipe_fd);

    if (!handover) {
        fprintf(stderr, "report-writer: --no-handover, keeping fd %d open\n",
                pipe_fd);
        for (;;)
            pause();
    }

    int s = connect_retry(sock_path);
    if (s < 0) {
        fprintf(stderr, "report-writer: cannot connect to %s: %s\n",
                sock_path, strerror(errno));
        close(pipe_fd);
        return 1;
    }

    struct msghdr mh;
    union {
        struct cmsghdr align;
        char buf[CMSG_SPACE(sizeof(int))];
    } cbuf;
    char data[] = "FD";
    memset(&mh, 0, sizeof(mh));
    memset(&cbuf, 0, sizeof(cbuf));
    struct iovec iov = { .iov_base = data, .iov_len = sizeof(data) };
    mh.msg_iov = &iov;
    mh.msg_iovlen = 1;
    mh.msg_control = cbuf.buf;
    mh.msg_controllen = sizeof(cbuf.buf);
    struct cmsghdr *cm = CMSG_FIRSTHDR(&mh);
    cm->cmsg_level = SOL_SOCKET;
    cm->cmsg_type = SCM_RIGHTS;
    cm->cmsg_len = CMSG_LEN(sizeof(int));
    memcpy(CMSG_DATA(cm), &pipe_fd, sizeof(int));

    if (sendmsg(s, &mh, MSG_NOSIGNAL) < 0) {
        fprintf(stderr, "report-writer: SCM_RIGHTS send failed: %s\n",
                strerror(errno));
        close(s);
        close(pipe_fd);
        return 1;
    }

    /* Our own copy of the write end goes away here.  The descriptor now lives
     * only in the helper's socket receive queue until it is received. */
    close(pipe_fd);
    close(s);
    fprintf(stderr, "report-writer: own write fd closed, fd passed over %s\n",
            sock_path);

    free(buf);
    return 0;
}
