/* Linux OCaml Unix binding. Only the private, scoped listing owns this
   directory handle. No concurrent reader or closer can reuse the entry. */
#define _GNU_SOURCE
#include <dirent.h>
#include <errno.h>
#include <caml/alloc.h>
#include <caml/fail.h>
#include <caml/memory.h>
#include <caml/signals.h>
#include <caml/unixsupport.h>

CAMLprim value storage_read_dir_entry(value handle)
{
    CAMLparam1(handle);
    DIR *dir = DIR_Val(handle);
    if (!dir)
        caml_unix_error(EBADF, "readdir", Nothing);

    caml_enter_blocking_section();
    errno = 0;
    struct dirent64 *entry = readdir64(dir);
    int error = errno;
    caml_leave_blocking_section();

    if (entry)
        CAMLreturn(caml_copy_string(entry->d_name));
    if (error)
        caml_unix_error(error, "readdir", Nothing);
    caml_raise_end_of_file();
}
