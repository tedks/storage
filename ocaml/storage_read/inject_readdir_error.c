/* Test-only linker wrapper. Return one real name, then fail the next call.
   No assumptions about directory order or the position of dot entries. */
#define _GNU_SOURCE
#include <dirent.h>
#include <errno.h>
#include <string.h>

extern struct dirent64 *__real_readdir64(DIR *);

struct dirent64 *__wrap_readdir64(DIR *dir)
{
    static int delivered;
    if (delivered) {
        errno = EIO;
        return NULL;
    }
    struct dirent64 *entry = __real_readdir64(dir);
    if (entry && strcmp(entry->d_name, ".") && strcmp(entry->d_name, ".."))
        delivered = 1;
    return entry;
}
