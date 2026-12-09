/*
 * fd_helper.c - auxiliary process that receives the report pipe's write end
 * over a Unix domain socket (SCM_RIGHTS).
 *
 * The hand-off uses its own listening socket so that the control protocol can
 * never consume the descriptor by accident.  Until this process actually
 * receives the descriptor it is in flight: it lives in the socket's receive
 * queue, is in no process's fd table, and yet the pipe stays open.
 *
 * The "queued but not received" state is observable from the kernel: PEEK
 * polls the accepted hand-off connection for POLLIN without consuming the
 * queued message.
 *
 * Control protocol (one text command per line over SOCK_STREAM, one JSON
 * line back):
 *   PING   -> {"pong":true}
 *   PEEK   -> {"queued":true|false,"peer_closed":true|false}
 *   RECV   -> {"received":1,"fd":N,"sender_pid":N} | {"received":0,...}
 *   STAT   -> {"held":[{"fd":N,"pid":N}...],"count":N}
 *   DRAIN  -> {"drained":N}
 *   QUIT   -> {"drained":N}, then exit
 */
#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <poll.h>
#include <signal.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/ioctl.h>
#include <sys/un.h>
#include <unistd.h>

#ifndef MSG_CMSG_CLOEXEC
#define MSG_CMSG_CLOEXEC 0
#endif

#define MAX_HELD 64

struct held_fd {
    int fd;
    int sender_pid;
};

static struct held_fd g_held[MAX_HELD];
static int g_nheld;
static int g_handoff_conn = -1;
static int g_handoff_peer = -1;
static int g_handoff_lsock = -1;
static volatile sig_atomic_t g_stop;
static volatile sig_atomic_t g_quit;

static void on_sig(int sig)
{
    (void)sig;
    g_stop = 1;
}

static void close_all_held(void)
{
    for (int i = 0; i < g_nheld; i++)
        close(g_held[i].fd);
    g_nheld = 0;
}

static void bind_unix(const char *path, int *out)
{
    struct stat st;
    if (lstat(path, &st) == 0 && S_ISSOCK(st.st_mode))
        unlink(path);
    int s = socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (s < 0) {
        fprintf(stderr, "fd-helper: socket: %s\n", strerror(errno));
        exit(1);
    }
    struct sockaddr_un sa;
    memset(&sa, 0, sizeof(sa));
    sa.sun_family = AF_UNIX;
    if (strlen(path) >= sizeof(sa.sun_path)) {
        fprintf(stderr, "fd-helper: socket path too long: %s\n", path);
        exit(1);
    }
    strcpy(sa.sun_path, path);
    if (bind(s, (struct sockaddr *)&sa, sizeof(sa)) != 0 ||
        listen(s, 16) != 0) {
        fprintf(stderr, "fd-helper: bind/listen %s: %s\n", path,
                strerror(errno));
        exit(1);
    }
    chmod(path, 0600);
    *out = s;
}

static int peer_pid(int fd)
{
    int pid = -1;
#ifdef SO_PEERCRED
    struct ucred cred;
    socklen_t clen = sizeof(cred);
    if (getsockopt(fd, SOL_SOCKET, SO_PEERCRED, &cred, &clen) == 0)
        pid = (int)cred.pid;
#else
    (void)fd;
#endif
    return pid;
}

/* Accept the pending hand-off connection, if any.  The connection is left
 * untouched: queued SCM_RIGHTS messages stay queued until RECV. */
static void ensure_handoff_conn(void)
{
    if (g_handoff_conn >= 0 || g_handoff_lsock < 0)
        return;
    struct pollfd p = { .fd = g_handoff_lsock, .events = POLLIN };
    if (poll(&p, 1, 0) <= 0)
        return;
    int c = accept(g_handoff_lsock, NULL, NULL);
    if (c < 0)
        return;
    fcntl(c, F_SETFD, fcntl(c, F_GETFD) | FD_CLOEXEC);
    g_handoff_conn = c;
    g_handoff_peer = peer_pid(c);
}

/* Returns fd, -1 on error, -2 without SCM_RIGHTS, -3 peer closed. */
static int recv_fd(int sock, int *out_pid)
{
    struct msghdr mh;
    union {
        struct cmsghdr align;
        char buf[CMSG_SPACE(sizeof(int))];
    } cbuf;
    char data[64];
    memset(&mh, 0, sizeof(mh));
    memset(&cbuf, 0, sizeof(cbuf));
    struct iovec iov = { .iov_base = data, .iov_len = sizeof(data) };
    mh.msg_iov = &iov;
    mh.msg_iovlen = 1;
    mh.msg_control = cbuf.buf;
    mh.msg_controllen = sizeof(cbuf.buf);

    ssize_t n = recvmsg(sock, &mh, MSG_CMSG_CLOEXEC);
    if (n < 0)
        return -1;
    if (n == 0)
        return -3;
    *out_pid = g_handoff_peer;

    for (struct cmsghdr *cm = CMSG_FIRSTHDR(&mh); cm;
         cm = CMSG_NXTHDR(&mh, cm)) {
        if (cm->cmsg_level != SOL_SOCKET || cm->cmsg_type != SCM_RIGHTS)
            continue;
        int fd = -1;
        memcpy(&fd, CMSG_DATA(cm), sizeof(int));
        if (!(mh.msg_flags & MSG_CMSG_CLOEXEC)) {
            int flags = fcntl(fd, F_GETFD);
            if (flags >= 0)
                fcntl(fd, F_SETFD, flags | FD_CLOEXEC);
        }
        return fd;
    }
    return -2;
}

static void send_line(int fd, const char *fmt, ...)
{
    char line[2048];
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(line, sizeof(line), fmt, ap);
    va_end(ap);
    size_t len = strlen(line);
    size_t off = 0;
    while (off < len) {
        ssize_t n = write(fd, line + off, len - off);
        if (n < 0) {
            if (errno == EINTR)
                continue;
            return;
        }
        off += (size_t)n;
    }
    (void)!write(fd, "\n", 1);
}

/* Returns 0 to keep the connection, -1 to exit. */
static int handle_command(const char *cmd, int conn)
{
    if (!strcmp(cmd, "PING")) {
        send_line(conn, "{\"pong\":true}");
        return 0;
    }
    if (!strcmp(cmd, "PEEK")) {
        ensure_handoff_conn();
        if (g_handoff_conn < 0) {
            send_line(conn, "{\"queued\":false,\"peer_closed\":false,\"connected\":false}");
            return 0;
        }
        struct pollfd p = { .fd = g_handoff_conn, .events = POLLIN };
        int r = poll(&p, 1, 0);
        int closed = (r > 0) && (p.revents & POLLHUP);
        int has_msg = 0;
        /* A queued SCM_RIGHTS message carries a small payload, so the
         * number of readable bytes on the hand-off socket is a reliable
         * "something is waiting to be received" signal.  POLLIN alone is
         * not: the stream can keep reporting readability at EOF. */
#ifdef FIONREAD
        {
            int avail = 0;
            if (ioctl(g_handoff_conn, FIONREAD, &avail) == 0)
                has_msg = avail;
        }
#else
        has_msg = (r > 0) && (p.revents & POLLIN);
#endif
        int queued = has_msg > 0;
        send_line(conn,
                  "{\"queued\":%s,\"peer_closed\":%s,\"readable\":%d,"
                  "\"held\":%d,\"connected\":true}",
                  queued ? "true" : "false", closed ? "true" : "false",
                  has_msg, g_nheld);
        return 0;
    }
    if (!strcmp(cmd, "RECV")) {
        ensure_handoff_conn();
        if (g_handoff_conn < 0) {
            send_line(conn, "{\"received\":0,\"queued\":false}");
            return 0;
        }
        struct pollfd p = { .fd = g_handoff_conn, .events = POLLIN };
        int r = poll(&p, 1, 0);
#ifdef FIONREAD
        int avail = 0;
        if (r > 0 && (p.revents & POLLIN))
            (void)ioctl(g_handoff_conn, FIONREAD, &avail);
        if (r <= 0 || !(p.revents & POLLIN) || avail == 0) {
#else
        if (r <= 0 || !(p.revents & POLLIN)) {
#endif
            send_line(conn, "{\"received\":0,\"queued\":false}");
            return 0;
        }
        int pid = -1;
        int fd = recv_fd(g_handoff_conn, &pid);
        if (fd == -3) {
            send_line(conn, "{\"received\":0,\"closed\":true}");
            return 0;
        }
        if (fd < 0) {
            send_line(conn, "{\"received\":0,\"error\":\"recvmsg\"}");
            return 0;
        }
        /* the descriptor is now part of this process's fd table */
        if (g_nheld >= MAX_HELD) {
            close(fd);
            send_line(conn, "{\"received\":0,\"error\":\"table full\"}");
            return 0;
        }
        fcntl(fd, F_SETFL, fcntl(fd, F_GETFL) | O_NONBLOCK);
        g_held[g_nheld].fd = fd;
        g_held[g_nheld].sender_pid = pid;
        g_nheld++;
        fprintf(stderr, "fd-helper: received fd %d from pid %d\n", fd, pid);
        send_line(conn, "{\"received\":1,\"fd\":%d,\"sender_pid\":%d}", fd, pid);
        return 0;
    }
    if (!strcmp(cmd, "STAT")) {
        char buf[2048];
        size_t len = 0;
        len += (size_t)snprintf(buf + len, sizeof(buf) - len, "{\"held\":[");
        for (int i = 0; i < g_nheld; i++)
            len += (size_t)snprintf(buf + len, sizeof(buf) - len,
                                    "%s{\"fd\":%d,\"sender_pid\":%d}",
                                    i ? "," : "", g_held[i].fd,
                                    g_held[i].sender_pid);
        len += (size_t)snprintf(buf + len, sizeof(buf) - len,
                                "],\"count\":%d}", g_nheld);
        send_line(conn, "%s", buf);
        return 0;
    }
    if (!strcmp(cmd, "DRAIN") || !strcmp(cmd, "QUIT")) {
        int n = g_nheld;
        close_all_held();
        fprintf(stderr, "fd-helper: closed %d held descriptor(s)\n", n);
        send_line(conn, "{\"drained\":%d}", n);
        if (!strcmp(cmd, "QUIT"))
            g_quit = 1;
        return g_quit ? -1 : 0;
    }
    send_line(conn, "{\"error\":\"unknown command\"}");
    return 0;
}

static void serve_client(int c)
{
    char line[1024];
    size_t len = 0;
    while (!g_stop) {
        char chunk[256];
        ssize_t n = read(c, chunk, sizeof(chunk));
        if (n <= 0) {
            if (n < 0 && errno == EINTR)
                continue;
            return;
        }
        for (ssize_t k = 0; k < n; k++) {
            char ch = chunk[k];
            if (ch == '\r')
                continue;
            if (ch == '\n') {
                if (len == 0) {
                    if (k > 0) {
                        /* no complete line yet? fall through */
                    }
                    continue;
                }
                line[len] = '\0';
                if (handle_command(line, c) != 0)
                    return;
                len = 0;
                continue;
            }
            if (len < sizeof(line) - 1)
                line[len++] = ch;
        }
        /* flush a trailing line that did not end in '\n' yet is complete?
         * protocol always terminates lines, so nothing to do */
    }
}

int main(int argc, char **argv)
{
    char handoff_def[256];
    char control_def[256];
    const char *handoff = NULL;
    const char *control = NULL;

    for (int i = 1; i < argc; i++) {
        if (!strcmp(argv[i], "--socket") && i + 1 < argc)
            handoff = argv[++i];
        else if (!strcmp(argv[i], "--control") && i + 1 < argc)
            control = argv[++i];
        else if (!strcmp(argv[i], "--help") || !strcmp(argv[i], "-h")) {
            fprintf(stderr, "usage: %s [--socket PATH] [--control PATH]\n",
                    argv[0]);
            return 0;
        } else {
            fprintf(stderr, "fd-helper: unknown argument %s\n", argv[i]);
            return 2;
        }
    }
    if (!handoff) {
        snprintf(handoff_def, sizeof(handoff_def), "/tmp/report-handoff-%d.sock",
                 (int)getpid());
        handoff = handoff_def;
    }
    if (!control) {
        snprintf(control_def, sizeof(control_def), "/tmp/report-control-%d.sock",
                 (int)getpid());
        control = control_def;
    }

    signal(SIGPIPE, SIG_IGN);
    signal(SIGTERM, on_sig);
    signal(SIGINT, on_sig);

    int control_sock = -1;
    bind_unix(handoff, &g_handoff_lsock);
    bind_unix(control, &control_sock);

    send_line(STDOUT_FILENO, "{\"listening\":\"%s\",\"control\":\"%s\",\"pid\":%d}", handoff,
              control, (int)getpid());
    fprintf(stderr, "fd-helper: hand-off %s, control %s\n", handoff, control);

    struct pollfd pfd = { .fd = control_sock, .events = POLLIN };
    while (!g_stop && !g_quit) {
        int r = poll(&pfd, 1, 500);
        if (r < 0) {
            if (errno == EINTR)
                continue;
            break;
        }
        if (r == 0)
            continue;
        int c = accept(control_sock, NULL, NULL);
        if (c < 0)
            continue;
        fcntl(c, F_SETFD, fcntl(c, F_GETFD) | FD_CLOEXEC);
        serve_client(c);
        close(c);
    }

    close_all_held();
    if (g_handoff_conn >= 0)
        close(g_handoff_conn);
    close(control_sock);
    close(g_handoff_lsock);
    unlink(handoff);
    unlink(control);
    return 0;
}
