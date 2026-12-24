/* Linux, libfuse 2 and OCaml 5.3. Keep the runtime lock across fuse_main:
   -f -s makes every callback run on the thread that entered this stub. */
#define _FILE_OFFSET_BITS 64
#define FUSE_USE_VERSION 26
#include <fuse.h>
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <caml/alloc.h>
#include <caml/callback.h>
#include <caml/fail.h>
#include <caml/memory.h>
#include <caml/unixsupport.h>

/* Callers root heap arguments and results. Registered Mount_ops closures
   return ('a, Unix.error) result. Keep a raised exception separate from
   an ordinary Error constructor. */
static int invoke(const char *name, int count, value args[], value *out)
{
    CAMLparam0();
    CAMLlocalresult(reply);
    const value *fn = caml_named_value(name);
    if (!fn)
        CAMLreturnT(int, -EIO);
    reply = caml_callbackN_res(*fn, count, args);
    if (caml_result_is_exception(reply))
        CAMLreturnT(int, -EIO);
    value result = caml_get_value_or_raise(reply);
    if (Tag_val(result) != 0) {
        int error = caml_unix_code_of_unix_error(Field(result, 0));
        CAMLreturnT(int, error > 0 ? -error : -EIO);
    }
    *out = Field(result, 0);
    CAMLreturnT(int, 0);
}

extern void storage_mount_unpack(value info, struct stat *st);

static int attributes(const char *name, value arg, struct stat *st)
{
    CAMLparam1(arg);
    CAMLlocal1(info);
    int error = invoke(name, 1, &arg, &info);
    if (error)
        CAMLreturnT(int, error);

    storage_mount_unpack(info, st);
    CAMLreturnT(int, 0);
}

static int mount_getattr(const char *path, struct stat *st)
{
    return attributes("storage_getattr", caml_copy_string(path), st);
}

static int mount_fgetattr(const char *path, struct stat *st,
                          struct fuse_file_info *fi)
{
    (void)path;
    return attributes("storage_fgetattr", Val_long(fi->fh), st);
}

static int open_handle(const char *path, struct fuse_file_info *fi, int mode)
{
    CAMLparam0();
    CAMLlocal1(handle);
    CAMLlocalN(args, 4);
    int access = fi->flags & O_ACCMODE;
    if (access != O_RDONLY && access != O_WRONLY && access != O_RDWR)
        CAMLreturnT(int, -EINVAL);
    args[0] = caml_copy_string(path);
    args[1] = Val_int(access);
    args[2] = Val_int(mode);
    args[3] = Val_bool(fi->flags & O_TRUNC);
    int error = invoke("storage_open_file", 4, args, &handle);
    if (error)
        CAMLreturnT(int, error);
    if (Long_val(handle) <= 0)
        CAMLreturnT(int, -EIO);
    fi->fh = Long_val(handle);
    fi->direct_io = 1;
    fi->keep_cache = 0;
    CAMLreturnT(int, 0);
}

static int mount_open(const char *path, struct fuse_file_info *fi)
{
    return open_handle(path, fi, -1);
}

static int mount_create(const char *path, mode_t mode, struct fuse_file_info *fi)
{
    return open_handle(path, fi, mode & 0777);
}

static int mount_write(const char *path, const char *buf, size_t size, off_t offset,
                       struct fuse_file_info *fi)
{
    (void)path;
    CAMLparam0();
    CAMLlocal1(count);
    CAMLlocalN(args, 3);
    if (size > INT_MAX)
        CAMLreturnT(int, -EOVERFLOW);
    args[0] = Val_long(fi->fh);
    args[1] = caml_copy_int64(offset);
    args[2] = caml_alloc_initialized_string(size, buf);
    int error = invoke("storage_write", 3, args, &count);
    CAMLreturnT(int, error ? error : Int_val(count));
}

static int resize_file(const char *name, value arg, off_t length)
{
    CAMLparam1(arg);
    CAMLlocalN(args, 2);
    value unit;
    args[1] = caml_copy_int64(length);
    args[0] = arg;
    CAMLreturnT(int, invoke(name, 2, args, &unit));
}

static int mount_truncate(const char *path, off_t length)
{
    return resize_file("storage_truncate", caml_copy_string(path), length);
}

static int mount_ftruncate(const char *path, off_t length, struct fuse_file_info *fi)
{
    (void)path;
    return resize_file("storage_ftruncate", Val_long(fi->fh), length);
}

static int mount_fsync(const char *path, int data_only, struct fuse_file_info *fi)
{
    (void)path;
    (void)data_only;
    value handle = Val_long(fi->fh), unit;
    return invoke("storage_fsync", 1, &handle, &unit);
}

static int mount_read(const char *path, char *buf, size_t size, off_t offset,
                      struct fuse_file_info *fi)
{
    (void)path;
    CAMLparam0();
    CAMLlocal1(bytes);
    CAMLlocalN(args, 3);
    if (offset < 0)
        CAMLreturnT(int, -EINVAL);
    if (size > INT_MAX)
        CAMLreturnT(int, -EOVERFLOW);
    args[0] = Val_long(fi->fh);
    args[1] = caml_copy_int64(offset);
    args[2] = Val_long(size);
    int error = invoke("storage_read", 3, args, &bytes);
    if (error)
        CAMLreturnT(int, error);
    size_t len = caml_string_length(bytes);
    if (len > size)
        CAMLreturnT(int, -EIO);
    memcpy(buf, String_val(bytes), len);
    CAMLreturnT(int, (int)len);
}

static int mount_release(const char *path, struct fuse_file_info *fi)
{
    (void)path;
    value handle = Val_long(fi->fh), unit;
    return invoke("storage_release", 1, &handle, &unit);
}

/* A cookie indexes a single immutable listing, including the two dot
   entries. Track live roots so signal-driven teardown can also drop them. */
struct directory {
    value names;
    struct directory *next;
};

static int mount_opendir(const char *path, struct fuse_file_info *fi)
{
    CAMLparam0();
    CAMLlocal2(arg, names);
    arg = caml_copy_string(path);
    int error = invoke("storage_readdir", 1, &arg, &names);
    if (error)
        CAMLreturnT(int, error);

    struct directory **head = fuse_get_context()->private_data;
    struct directory *dir = malloc(sizeof(*dir));
    if (!dir)
        CAMLreturnT(int, -ENOMEM);
    dir->names = names;
    caml_register_generational_global_root(&dir->names);
    dir->next = *head;
    *head = dir;
    fi->fh = (uintptr_t)dir;
    CAMLreturnT(int, 0);
}

static int mount_readdir(const char *path, void *buf, fuse_fill_dir_t fill,
                         off_t offset, struct fuse_file_info *fi)
{
    (void)path;
    struct directory *dir = (struct directory *)(uintptr_t)fi->fh;
    if (!dir)
        return -EBADF;
    if (offset < 0)
        return -EINVAL;
    off_t end = (off_t)Wosize_val(dir->names) + 2;
    for (off_t i = offset; i < end; i++) {
        const char *name = i == 0 ? "." : i == 1 ? ".." :
                           String_val(Field(dir->names, i - 2));
        if (fill(buf, name, NULL, i + 1))
            break;
    }
    return 0;
}

static void drop_directory(struct directory **link)
{
    struct directory *dir = *link;
    *link = dir->next;
    caml_remove_generational_global_root(&dir->names);
    free(dir);
}

static int mount_releasedir(const char *path, struct fuse_file_info *fi)
{
    (void)path;
    struct directory **link = fuse_get_context()->private_data;
    while (*link && (uintptr_t)*link != fi->fh)
        link = &(*link)->next;
    if (!*link)
        return -EBADF;
    drop_directory(link);
    return 0;
}

static const struct fuse_operations operations = {
    .getattr = mount_getattr,
    .fgetattr = mount_fgetattr,
    .open = mount_open,
    .read = mount_read,
    .create = mount_create,
    .write = mount_write,
    .truncate = mount_truncate,
    .ftruncate = mount_ftruncate,
    .fsync = mount_fsync,
    .release = mount_release,
    .opendir = mount_opendir,
    .readdir = mount_readdir,
    .releasedir = mount_releasedir,
    .flag_nullpath_ok = 1,
    .flag_nopath = 1,
};

CAMLprim value storage_mount_run(value mountpoint, value writable)
{
    CAMLparam2(mountpoint, writable);
    if (!caml_string_is_c_safe(mountpoint) || String_val(mountpoint)[0] != '/')
        CAMLreturn(Val_int(1));
    /* argv must survive arbitrary collections during the loop. */
    char *path = strdup(String_val(mountpoint));
    if (!path) {
        perror("mountpoint");
        CAMLreturn(Val_int(1));
    }
    char *argv[] = {
        "storage_mount", "-f", "-s", "-o",
        Bool_val(writable)
          ? "rw,default_permissions,direct_io,attr_timeout=0,entry_timeout=0,negative_timeout=0"
          : "ro,default_permissions,direct_io,attr_timeout=0,entry_timeout=0,negative_timeout=0",
        path, NULL
    };
    struct directory *dirs = NULL;
    int status = 1;

    /* libfuse installs its exit handlers only over SIG_DFL. An inherited
       ignore or OCaml handler would otherwise leave the loop blocked. */
    const int signals[] = {SIGHUP, SIGINT, SIGTERM, SIGPIPE};
    struct sigaction saved[sizeof(signals) / sizeof(signals[0])];
    struct sigaction action = {.sa_handler = SIG_DFL};
    sigemptyset(&action.sa_mask);
    size_t n = 0;
    for (; n < sizeof(signals) / sizeof(signals[0]); n++) {
        if (sigaction(signals[n], &action, &saved[n]) < 0) {
            perror("sigaction");
            goto cleanup;
        }
    }
    status = fuse_main(sizeof(argv) / sizeof(argv[0]) - 1, argv,
                       &operations, &dirs);
cleanup:
    while (n > 0) {
        n--;
        if (sigaction(signals[n], &saved[n], NULL) < 0) {
            perror("sigaction");
            status = 1;
        }
    }
    while (dirs)
        drop_directory(&dirs);
    free(path);
    CAMLreturn(Val_int(status));
}
