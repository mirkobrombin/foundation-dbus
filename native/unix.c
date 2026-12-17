#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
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

int dbus_unix_connect(const char *path, uint32_t abstract)
{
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

int dbus_unix_read(int fd, uint8_t *buffer, size_t length, struct fd_list *files)
{
    while (length > 0) {
        union {
            struct cmsghdr alignment;
            uint8_t bytes[CMSG_SPACE(DBUS_MAX_FDS * sizeof(int))];
        } control;
        struct iovec data = { .iov_base = buffer, .iov_len = length };
        struct msghdr message = {
            .msg_iov = &data,
            .msg_iovlen = 1,
            .msg_control = control.bytes,
            .msg_controllen = sizeof control.bytes,
        };
        ssize_t read = recvmsg(fd, &message, MSG_CMSG_CLOEXEC);
        if (read < 0 && errno == EINTR)
            continue;
        if (read < 0)
            return -1;
        if (read == 0)
            return 0;

        int invalid = (message.msg_flags & MSG_CTRUNC) != 0;
        for (struct cmsghdr *header = CMSG_FIRSTHDR(&message);
             header;
             header = CMSG_NXTHDR(&message, header)) {
            if (header->cmsg_level != SOL_SOCKET || header->cmsg_type != SCM_RIGHTS)
                continue;

            size_t count = (header->cmsg_len - CMSG_LEN(0)) / sizeof(int);
            for (size_t i = 0; i < count; i++) {
                int received;
                memcpy(&received, CMSG_DATA(header) + i * sizeof(int), sizeof received);
                if (files && files->count < DBUS_MAX_FDS) {
                    files->descriptors[files->count++] = received;
                } else {
                    close(received);
                    invalid = 1;
                }
            }
        }
        if (invalid)
            return -2;

        buffer += read;
        length -= (size_t)read;
    }
    return 1;
}

int dbus_unix_write(int fd, const uint8_t *buffer, size_t length,
                    const struct fd_list *files)
{
    uint32_t count = dbus_fds_count(files);
    if (count > 0) {
        union {
            struct cmsghdr alignment;
            uint8_t bytes[CMSG_SPACE(DBUS_MAX_FDS * sizeof(int))];
        } control;
        struct iovec data = { .iov_base = (void *)buffer, .iov_len = length };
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
        ssize_t written;
        do {
            written = sendmsg(fd, &message, MSG_NOSIGNAL);
        } while (written < 0 && errno == EINTR);
        if (written <= 0)
            return 0;

        buffer += written;
        length -= (size_t)written;
    }

    while (length > 0) {
        ssize_t written = send(fd, buffer, length, MSG_NOSIGNAL);
        if (written < 0 && errno == EINTR)
            continue;
        if (written <= 0)
            return 0;

        buffer += written;
        length -= (size_t)written;
    }
    return 1;
}
