/* An NFS server that makes a hard link and loses the answer (link(2) describes it).
 *
 * The first hard link of a *.metadata.json is made, and is reported as "file exists".
 * LINK_LOST names a file that arms it: the link that disarms it, by removing that
 * file, is the one whose answer is lost.
 *
 * cc -shared -fPIC -o lost_link.so lost_link.c -ldl; LD_PRELOAD=./lost_link.so ... */
#define _GNU_SOURCE
#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

int linkat(int from_dir, const char *from, int to_dir, const char *to, int flags) {
  static int (*real)(int, const char *, int, const char *, int);
  if (!real) real = dlsym(RTLD_NEXT, "linkat");
  int made = real(from_dir, from, to_dir, to, flags);
  const char *armed = getenv("LINK_LOST");
  if (made == 0 && armed && strstr(to, ".metadata.json") && unlink(armed) == 0) {
    errno = EEXIST;
    return -1;
  }
  return made;
}

int link(const char *from, const char *to) {
  return linkat(AT_FDCWD, from, AT_FDCWD, to, 0);
}
