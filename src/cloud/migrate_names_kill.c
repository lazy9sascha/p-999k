// Stop a process at one of its own state-changing system calls. Test use only, macOS only.
//
// KILL_ROOT   count only calls that change an entry below this directory
// KILL_AT     number of the call to stop at
// KILL_ERRNO  return this error from that call and continue, without a kill
// KILL_LOG    append every counted call to this file
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <signal.h>
#include <stdarg.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/uio.h>
#include <unistd.h>

static const char *root;
static int stop_at, stop_errno, log_fd = -1;
static atomic_int calls;

__attribute__((constructor)) static void start(void) {
    root = getenv("KILL_ROOT");
    if (getenv("KILL_AT")) stop_at = atoi(getenv("KILL_AT"));
    if (getenv("KILL_ERRNO")) stop_errno = atoi(getenv("KILL_ERRNO"));
    if (getenv("KILL_LOG")) log_fd = open(getenv("KILL_LOG"), O_WRONLY | O_CREAT | O_APPEND, 0600);
}

// Return 1 if the call must fail. A kill does not return.
static int reached(const char *call, const char *path) {
    if (!root || strncmp(path, root, strlen(root)) != 0) return 0;
    int number = atomic_fetch_add(&calls, 1) + 1;
    if (log_fd >= 0) dprintf(log_fd, "%s %s\n", call, path + strlen(root));
    if (number != stop_at) return 0;
    if (!stop_errno) {
        kill(getpid(), SIGKILL);
        for (;;) pause();
    }
    errno = stop_errno;
    return 1;
}

static int reached_at(const char *call, int dir, const char *name) {
    char path[2 * PATH_MAX] = "";
    if (name[0] != '/' && dir != AT_FDCWD && fcntl(dir, F_GETPATH, path) == 0) strcat(path, "/");
    strlcat(path, name, sizeof path);
    return reached(call, path);
}

static int reached_fd(const char *call, int fd) {
    char path[PATH_MAX];
    struct stat info;
    if (fstat(fd, &info) != 0 || !S_ISREG(info.st_mode) || fcntl(fd, F_GETPATH, path) != 0) return 0;
    return reached(call, path);
}

static int creates(int dir, const char *name, int flags) {
    struct stat info;
    return (flags & O_TRUNC) ||
        ((flags & O_CREAT) && fstatat(dir, name, &info, AT_SYMLINK_NOFOLLOW) != 0);
}

#define REPLACE(name)                                                             \
    __attribute__((used, section("__DATA,__interpose"))) static const void *const \
        pair_##name[2] = {(const void *)my_##name, (const void *)name}

static int my_open(const char *path, int flags, ...) {
    va_list rest;
    va_start(rest, flags);
    int mode = flags & O_CREAT ? va_arg(rest, int) : 0;
    va_end(rest);
    if (creates(AT_FDCWD, path, flags) && reached("create", path)) return -1;
    return open(path, flags, mode);
}
REPLACE(open);

static int my_openat(int dir, const char *path, int flags, ...) {
    va_list rest;
    va_start(rest, flags);
    int mode = flags & O_CREAT ? va_arg(rest, int) : 0;
    va_end(rest);
    if (creates(dir, path, flags) && reached_at("create", dir, path)) return -1;
    return openat(dir, path, flags, mode);
}
REPLACE(openat);

// A killed process does not lose what it wrote, so a sync changes nothing here. Skipping it
// makes thousands of runs possible.
static int my_fcntl(int fd, int command, ...) {
    va_list rest;
    va_start(rest, command);
    void *argument = va_arg(rest, void *);
    va_end(rest);
    if (command == F_FULLFSYNC || command == F_BARRIERFSYNC) return 0;
    return fcntl(fd, command, argument);
}
REPLACE(fcntl);
static int my_fsync(int fd) { return fd < 0 ? -1 : 0; }
REPLACE(fsync);

#define PATH_CALL(name, label, parameters, arguments)                             \
    static int my_##name parameters { return reached(label, path) ? -1 : name arguments; } \
    REPLACE(name)
#define AT_CALL(name, label, parameters, arguments)                               \
    static int my_##name parameters { return reached_at(label, dir, path) ? -1 : name arguments; } \
    REPLACE(name)
#define FD_CALL(type, name, label, parameters, arguments)                         \
    static type my_##name parameters { return reached_fd(label, fd) ? -1 : name arguments; } \
    REPLACE(name)

PATH_CALL(mkdir, "mkdir", (const char *path, mode_t mode), (path, mode));
PATH_CALL(rmdir, "rmdir", (const char *path), (path));
PATH_CALL(unlink, "unlink", (const char *path), (path));
PATH_CALL(chmod, "chmod", (const char *path, mode_t mode), (path, mode));
PATH_CALL(link, "link", (const char *from, const char *path), (from, path));
PATH_CALL(symlink, "symlink", (const char *from, const char *path), (from, path));
PATH_CALL(rename, "rename", (const char *from, const char *path), (from, path));
PATH_CALL(renamex_np, "rename_excl_or_swap", (const char *from, const char *path, unsigned flags),
          (from, path, flags));
AT_CALL(mkdirat, "mkdir", (int dir, const char *path, mode_t mode), (dir, path, mode));
AT_CALL(unlinkat, "unlink", (int dir, const char *path, int flags), (dir, path, flags));
AT_CALL(linkat, "link", (int from_dir, const char *from, int dir, const char *path, int flags),
        (from_dir, from, dir, path, flags));
AT_CALL(renameat, "rename", (int from_dir, const char *from, int dir, const char *path),
        (from_dir, from, dir, path));
AT_CALL(renameatx_np, "rename_excl_or_swap",
        (int from_dir, const char *from, int dir, const char *path, unsigned flags),
        (from_dir, from, dir, path, flags));
FD_CALL(ssize_t, write, "write", (int fd, const void *data, size_t size), (fd, data, size));
FD_CALL(ssize_t, writev, "write", (int fd, const struct iovec *data, int count), (fd, data, count));
FD_CALL(ssize_t, pwrite, "write", (int fd, const void *data, size_t size, off_t at), (fd, data, size, at));
FD_CALL(int, ftruncate, "truncate", (int fd, off_t size), (fd, size));
FD_CALL(int, fchmod, "chmod", (int fd, mode_t mode), (fd, mode));
