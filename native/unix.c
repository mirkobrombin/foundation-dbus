#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <poll.h>
#include <stddef.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>

#define DBUS_MAX_FDS 253

struct fd_list {
    uint32_t count;
    int descriptors[DBUS_MAX_FDS];
};

struct fd_list *dbus_fds_new(void)
{
    return calloc(1, sizeof(struct fd_list));
}

void dbus_fds_free(struct fd_list *list)
{
    if (!list)
        return;

    for (uint32_t i = 0; i < list->count; i++)
        if (list->descriptors[i] >= 0)
            close(list->descriptors[i]);
    free(list);
}

uint32_t dbus_fds_count(const struct fd_list *list)
{
    return list ? list->count : 0;
}

int dbus_fd_dup(int fd)
{
    return fcntl(fd, F_DUPFD_CLOEXEC, 0);
}

int dbus_fds_add(struct fd_list *list, int fd)
{
    if (!list || list->count >= DBUS_MAX_FDS)
        return 0;

    int copy = dbus_fd_dup(fd);
    if (copy < 0)
        return 0;

    list->descriptors[list->count++] = copy;
    return 1;
}

int dbus_fds_take(struct fd_list *list, uint32_t index)
{
    if (!list || index >= list->count)
        return -1;

    int fd = list->descriptors[index];
    list->descriptors[index] = -1;
    return fd;
}

struct fd_list *dbus_fds_copy(const struct fd_list *list)
{
    struct fd_list *copy = dbus_fds_new();
    if (!copy || !list)
        return copy;

    for (uint32_t i = 0; i < list->count; i++) {
        int fd = list->descriptors[i];
        if (fd < 0) {
            copy->descriptors[copy->count++] = -1;
            continue;
        }
        if (!dbus_fds_add(copy, fd)) {
            dbus_fds_free(copy);
            return NULL;
        }
    }
    return copy;
}

int dbus_unix_connect(uintptr_t source, uint32_t abstract)
{
    const char *path = (const char *)source;
    struct sockaddr_un address = { .sun_family = AF_UNIX };
    size_t length = strlen(path);
    if (length == 0 || length >= sizeof address.sun_path)
        return -1;

    if (abstract)
        memcpy(address.sun_path + 1, path, length);
    else
        memcpy(address.sun_path, path, length + 1);

    int fd = socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (fd < 0)
        return -1;

    socklen_t address_length = offsetof(struct sockaddr_un, sun_path) + length + 1;
    int result;
    do {
        result = connect(fd, (const struct sockaddr *)&address, address_length);
    } while (result < 0 && errno == EINTR);

    if (result < 0) {
        close(fd);
        return -1;
    }
    return fd;
}

void dbus_unix_close(int fd, int direction)
{
    if (fd < 0)
        return;
    if (direction >= 0)
        shutdown(fd, direction);
    close(fd);
}

int dbus_unix_abort(int fd)
{
    return shutdown(fd, SHUT_RDWR) == 0;
}

enum { READ_WAIT_MS = 250, WRITE_WAIT_MS = 25 };

static int wait_fd(int fd, short events, int milliseconds)
{
    struct pollfd item = { .fd = fd, .events = events };
    int ready = poll(&item, 1, milliseconds);
    if (ready < 0 && errno == EINTR)
        return 0;
    return ready;
}

int dbus_unix_read(int fd, uintptr_t target, size_t length, struct fd_list *files)
{
    int ready = wait_fd(fd, POLLIN, READ_WAIT_MS);
    if (ready <= 0)
        return ready;

    union {
        struct cmsghdr alignment;
        uint8_t bytes[CMSG_SPACE(DBUS_MAX_FDS * sizeof(int))];
    } control;
    struct iovec data = { .iov_base = (void *)target, .iov_len = length };
    struct msghdr message = {
        .msg_iov = &data,
        .msg_iovlen = 1,
        .msg_control = control.bytes,
        .msg_controllen = sizeof control.bytes,
    };
    ssize_t received = recvmsg(fd, &message, MSG_CMSG_CLOEXEC | MSG_DONTWAIT);
    if (received < 0 && (errno == EINTR || errno == EAGAIN))
        return 0;
    if (received < 0)
        return -1;
    if (received == 0)
        return -3;

    int invalid = (message.msg_flags & MSG_CTRUNC) != 0;
    for (struct cmsghdr *header = CMSG_FIRSTHDR(&message);
         header;
         header = CMSG_NXTHDR(&message, header)) {
        if (header->cmsg_level != SOL_SOCKET || header->cmsg_type != SCM_RIGHTS)
            continue;

        size_t count = (header->cmsg_len - CMSG_LEN(0)) / sizeof(int);
        for (size_t i = 0; i < count; i++) {
            int descriptor;
            memcpy(&descriptor, CMSG_DATA(header) + i * sizeof(int), sizeof descriptor);
            if (files && files->count < DBUS_MAX_FDS) {
                files->descriptors[files->count++] = descriptor;
            } else {
                close(descriptor);
                invalid = 1;
            }
        }
    }
    return invalid ? -2 : (int)received;
}

int dbus_unix_read_line(int fd, uintptr_t target, size_t length)
{
    int ready = wait_fd(fd, POLLIN, READ_WAIT_MS);
    if (ready <= 0)
        return ready;

    char *line = (char *)target;
    size_t count = 0;
    while (count < length) {
        ssize_t received = recv(fd, line + count, 1, MSG_DONTWAIT);
        if (received < 0 && errno == EINTR)
            continue;
        if (received < 0 && errno == EAGAIN)
            break;
        if (received < 0)
            return -1;
        if (received == 0)
            return count > 0 ? (int)count : -3;
        if (line[count++] == '\n')
            break;
    }
    return (int)count;
}

int dbus_unix_write(int fd, uintptr_t source, size_t length, const struct fd_list *files)
{
    int ready = wait_fd(fd, POLLOUT, WRITE_WAIT_MS);
    if (ready <= 0)
        return ready;

    uint32_t count = dbus_fds_count(files);
    ssize_t written;
    if (count > 0) {
        union {
            struct cmsghdr alignment;
            uint8_t bytes[CMSG_SPACE(DBUS_MAX_FDS * sizeof(int))];
        } control;
        struct iovec data = { .iov_base = (void *)source, .iov_len = length };
        struct msghdr message = {
            .msg_iov = &data,
            .msg_iovlen = 1,
            .msg_control = control.bytes,
            .msg_controllen = CMSG_SPACE(count * sizeof(int)),
        };
        struct cmsghdr *header = CMSG_FIRSTHDR(&message);
        header->cmsg_level = SOL_SOCKET;
        header->cmsg_type = SCM_RIGHTS;
        header->cmsg_len = CMSG_LEN(count * sizeof(int));
        memcpy(CMSG_DATA(header), files->descriptors, count * sizeof(int));
        written = sendmsg(fd, &message, MSG_NOSIGNAL | MSG_DONTWAIT);
    } else {
        written = send(fd, (const void *)source, length, MSG_NOSIGNAL | MSG_DONTWAIT);
    }

    if (written < 0 && (errno == EINTR || errno == EAGAIN))
        return 0;
    return written <= 0 ? -1 : (int)written;
}
