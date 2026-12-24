/* Linux x86-64. Each response comes from one observation of the member. */
#define _FILE_OFFSET_BITS 64
#include <sys/stat.h>
#include <errno.h>
#include <string.h>
#include <caml/alloc.h>
#include <caml/memory.h>
#include <caml/unixsupport.h>

static value pack(const struct stat *st)
{
    CAMLparam0();
    CAMLlocal1(info);
    if (!S_ISDIR(st->st_mode) && !S_ISREG(st->st_mode))
        caml_unix_error(S_ISLNK(st->st_mode) ? ELOOP : EINVAL, "stat", Nothing);

    /* Mount_stat.t field order. A merged directory has no single link
       count; one signals that traversal cannot assume a leaf. */
    info = caml_alloc_tuple(12);
    /* Match storage.cache_metadata.reported_mode for path and handle. */
    mode_t mode = st->st_mode;
    if (S_ISREG(mode))
        mode &= ~(S_ISUID | S_ISGID);
    Store_field(info, 0, Val_long(mode));
    Store_field(info, 1, Val_long(st->st_uid));
    Store_field(info, 2, Val_long(st->st_gid));
    Store_field(info, 3, caml_copy_int64(st->st_size));
    Store_field(info, 4, caml_copy_int64(st->st_blocks));
    Store_field(info, 5, Val_long(S_ISDIR(st->st_mode) ? 1 : st->st_nlink));
    Store_field(info, 6, caml_copy_int64(st->st_atim.tv_sec));
    Store_field(info, 7, Val_long(st->st_atim.tv_nsec));
    Store_field(info, 8, caml_copy_int64(st->st_mtim.tv_sec));
    Store_field(info, 9, Val_long(st->st_mtim.tv_nsec));
    Store_field(info, 10, caml_copy_int64(st->st_ctim.tv_sec));
    Store_field(info, 11, Val_long(st->st_ctim.tv_nsec));
    CAMLreturn(info);
}

void storage_mount_unpack(value info, struct stat *st)
{
    memset(st, 0, sizeof(*st));
    st->st_mode = Long_val(Field(info, 0));
    st->st_uid = Long_val(Field(info, 1));
    st->st_gid = Long_val(Field(info, 2));
    st->st_size = Int64_val(Field(info, 3));
    st->st_blocks = Int64_val(Field(info, 4));
    st->st_nlink = Long_val(Field(info, 5));
    st->st_atim.tv_sec = Int64_val(Field(info, 6));
    st->st_atim.tv_nsec = Long_val(Field(info, 7));
    st->st_mtim.tv_sec = Int64_val(Field(info, 8));
    st->st_mtim.tv_nsec = Long_val(Field(info, 9));
    st->st_ctim.tv_sec = Int64_val(Field(info, 10));
    st->st_ctim.tv_nsec = Long_val(Field(info, 11));
}

CAMLprim value storage_mount_lstat(value path)
{
    CAMLparam1(path);
    struct stat st;
    caml_unix_check_path(path, "lstat");
    if (lstat(String_val(path), &st) == -1)
        caml_uerror("lstat", path);
    CAMLreturn(pack(&st));
}

CAMLprim value storage_mount_fstat(value fd)
{
    CAMLparam1(fd);
    struct stat st;
    if (fstat(Int_val(fd), &st) == -1)
        caml_uerror("fstat", Nothing);
    CAMLreturn(pack(&st));
}
