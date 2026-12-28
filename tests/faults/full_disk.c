/* A filesystem without hard links that fills up half way through a file.
 *
 * DISK_FULL is a part of the name of a metadata or a data file, such as "v3.", "-m0.avro"
 * or ".parquet". Its first write stops half way and every later one fails, as on a full
 * disk or an exhausted quota.
 *
 * cc -shared -fPIC -o full_disk.so full_disk.c -ldl; LD_PRELOAD=./full_disk.so ... */
#define _GNU_SOURCE
#include <dlfcn.h>
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

int link(const char *from, const char *to) {
  (void)from, (void)to;
  errno = EPERM;
  return -1;
}

int linkat(int from_dir, const char *from, int to_dir, const char *to, int flags) {
  (void)from_dir, (void)from, (void)to_dir, (void)to, (void)flags;
  errno = EPERM;
  return -1;
}

static int ends_in(const char *path, size_t n, const char *end) {
  size_t m = strlen(end);
  return n >= m && !strcmp(path + n - m, end);
}

static int is_the_file(int fd, const char *name) {
  char link[64], path[4096];
  snprintf(link, sizeof link, "/proc/self/fd/%d", fd);
  ssize_t n = readlink(link, path, sizeof path - 1);
  if (n <= 0) return 0;
  path[n] = 0;
  return strstr(path, name) &&
         (ends_in(path, n, ".metadata.json") || ends_in(path, n, ".avro") || ends_in(path, n, ".parquet"));
}

ssize_t write(int fd, const void *data, size_t n) {
  static ssize_t (*real)(int, const void *, size_t);
  static int half_written;
  if (!real) real = dlsym(RTLD_NEXT, "write");
  const char *name = getenv("DISK_FULL");
  if (!name || !is_the_file(fd, name)) return real(fd, data, n);
  if (!half_written && n > 100) {
    half_written = 1;
    return real(fd, data, n / 2);
  }
  errno = ENOSPC;
  return -1;
}
