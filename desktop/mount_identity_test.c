/* Exercise the native worker and actual Unix socket without a FUSE mount. */
#include "nautilus_additions.c"

#include <errno.h>
#include <glib/gstdio.h>
#include <stdarg.h>

static const char live_generation[] = "11111111111111111111111111111111";
static const char old_generation[] = "22222222222222222222222222222222";
static guint64 resolved_mount = 17;
static const char *resolved_generation = live_generation;
static guint nonce_reads;
static guint baseline_opens;
static guint root_opens;
static guint64 replacement_on_root_open;
static gboolean change_generation_on_root_open;
static const char *replace_directory_on_root_open;
static const char *move_destination;
static gboolean legacy_mount_ids;
static gboolean nested_directory_at_baseline;
static gboolean offset_time_namespace;
static const char *proc_status;

long __real_syscall(long number, ...);
int __real_stat(const char *path, struct stat *info);
gboolean __real_g_file_get_contents(const char *path, char **contents,
                                    gsize *length, GError **error);

gboolean __wrap_g_file_get_contents(const char *path, char **contents,
                                    gsize *length, GError **error)
{
    if (proc_status != NULL && strcmp(path, "/proc/self/status") == 0) {
        *contents = g_strdup(proc_status);
        if (length != NULL)
            *length = strlen(proc_status);
        return TRUE;
    }
    return __real_g_file_get_contents(path, contents, length, error);
}

int __wrap_stat(const char *path, struct stat *info)
{
    int result = __real_stat(path, info);
    if (result == 0 && offset_time_namespace && g_str_has_prefix(path, "/proc/") &&
        g_str_has_suffix(path, "/ns/time") && strcmp(path, "/proc/self/ns/time") != 0)
        info->st_ino++;
    return result;
}

long __wrap_syscall(long number, ...)
{
    g_assert_cmpint(number, ==, SYS_openat2);
    va_list args;
    va_start(args, number);
    int directory = va_arg(args, int);
    const char *path = va_arg(args, const char *);
    const struct open_how *how = va_arg(args, const struct open_how *);
    size_t size = va_arg(args, size_t);
    va_end(args);

    if (directory == AT_FDCWD) {
        if (how->resolve & RESOLVE_CACHED)
            baseline_opens++;
        else if (++root_opens == 2) {
            if (replacement_on_root_open != 0)
                resolved_mount = replacement_on_root_open;
            if (change_generation_on_root_open)
                resolved_generation = old_generation;
            if (replace_directory_on_root_open != NULL) {
                g_assert_cmpint(g_rename(replace_directory_on_root_open, move_destination), ==, 0);
                g_assert_cmpint(mkdir(replace_directory_on_root_open, 0700), ==, 0);
            }
        }
    } else if (how->resolve & RESOLVE_CACHED) {
        g_assert_cmpuint(how->resolve, ==, RESOLVE_NO_SYMLINKS | RESOLVE_NO_XDEV |
                                          RESOLVE_BENEATH | RESOLVE_CACHED);
        if (nested_directory_at_baseline) {
            g_assert_cmpstr(path, ==, "nested");
            errno = EXDEV;
            return -1;
        }
    }
    return __real_syscall(number, directory, path, how, size);
}

int __wrap_statx(int fd, const char *path, int flags, unsigned int mask, struct statx *info)
{
    g_assert_cmpint(fd, >=, 0);
    g_assert_cmpstr(path, ==, "");
    g_assert_cmpint(flags, ==, AT_EMPTY_PATH | AT_STATX_DONT_SYNC);
    if (mask == STATX_INO) {
        struct stat status;
        g_assert_cmpint(fstat(fd, &status), ==, 0);
        *info = (struct statx){ .stx_ino = status.st_ino, .stx_mask = STATX_INO };
        return 0;
    }
    g_assert_cmpuint(mask, ==, STATX_MNT_ID_UNIQUE);
    *info = (struct statx) {
        .stx_mnt_id = resolved_mount,
        .stx_mask = legacy_mount_ids ? STATX_MNT_ID : STATX_MNT_ID_UNIQUE,
    };
    return 0;
}

int __wrap_fstatfs(int fd, struct statfs *info)
{
    g_assert_cmpint(fd, >=, 0);
    info->f_type = FUSE_SUPER_MAGIC;
    return 0;
}

ssize_t __wrap_getxattr(const char *path, const char *name, void *value, size_t size)
{
    g_assert_true(g_str_has_prefix(path, "/proc/self/fd/"));
    g_assert_cmpstr(name, ==, GENERATION_XATTR);
    g_assert_cmpuint(size, ==, GENERATION_BYTES);
    nonce_reads++;
    memcpy(value, resolved_generation, size);
    return size;
}

typedef struct {
    GSocketListener *listener;
    const char *generation;
    const char *directory_hex;
    gint64 revision;
} FakeServer;

static gpointer reply(gpointer data)
{
    const FakeServer *server = data;
    g_autoptr(GError) error = NULL;
    g_autoptr(GSocketConnection) conn = g_socket_listener_accept(
        server->listener, NULL, NULL, &error);
    g_assert_no_error(error);
    g_socket_set_timeout(g_socket_connection_get_socket(conn), 2);
    g_autoptr(GDataInputStream) input = g_data_input_stream_new(
        g_io_stream_get_input_stream(G_IO_STREAM(conn)));
    g_autofree char *request = g_data_input_stream_read_line(input, NULL, NULL, &error);
    g_assert_no_error(error);
    g_assert_nonnull(request);
    g_assert_nonnull(strstr(request, "\"command\":\"desktop.changes.v2\""));
    g_autofree char *directory = g_strdup_printf(
        "\"directory_hex\":\"%s\"", server->directory_hex);
    g_assert_nonnull(strstr(request, directory));
    g_autofree char *requested_generation = g_strdup_printf(
        "\"generation\":\"%s\"", live_generation);
    g_assert_nonnull(strstr(request, requested_generation));
    g_autofree char *revision = g_strdup_printf("\"revision\":%" G_GINT64_FORMAT,
                                               server->revision);
    g_assert_nonnull(strstr(request, revision));
    if (server->revision == 0)
        g_assert_nonnull(strstr(request, "\"since_us\":42"));
    g_autofree char *frame = g_strdup_printf(
        "{\"status\":\"ok\",\"generation\":\"%s\",\"revision\":3,"
        "\"entries\":[[\"726f77\",\"regular\"]],\"removed\":[\"676f6e65\"]}\n",
        server->generation);
    g_assert_true(g_output_stream_write_all(g_io_stream_get_output_stream(G_IO_STREAM(conn)),
                                             frame, strlen(frame), NULL, NULL, &error));
    g_assert_no_error(error);
    return NULL;
}

static Additions *poll_once(const Subscription *sub)
{
    g_autoptr(GTask) task = g_task_new(NULL, NULL, NULL, NULL);
    worker(task, NULL, (gpointer)sub, NULL);
    return g_task_propagate_pointer(task, NULL);
}

static Additions *poll_with_reply(const Subscription *sub, const char *generation)
{
    g_autoptr(GError) error = NULL;
    g_autoptr(GSocketListener) listener = g_socket_listener_new();
    g_autoptr(GSocketAddress) address = g_unix_socket_address_new(sub->endpoint);
    g_assert_true(g_socket_listener_add_address(listener, address, G_SOCKET_TYPE_STREAM,
                                                 G_SOCKET_PROTOCOL_DEFAULT, NULL, NULL, &error));
    g_assert_no_error(error);
    FakeServer server = {
        .listener = listener, .generation = generation, .directory_hex = sub->directory_hex,
        .revision = sub->revision,
    };
    GThread *thread = g_thread_new("desktop-generation-test", reply, &server);
    Additions *result = poll_once(sub);
    g_thread_join(thread);
    g_assert_cmpint(unlink(sub->endpoint), ==, 0);
    return result;
}

typedef struct {
    guint creations;
    guint removals;
} RowEvents;

static void count_rows(GFileMonitor *monitor, GFile *file, GFile *other,
                       GFileMonitorEvent event, gpointer data)
{
    (void)monitor;
    (void)other;
    RowEvents *events = data;
    g_autofree char *name = g_file_get_basename(file);
    if (event == G_FILE_MONITOR_EVENT_CREATED && g_strcmp0(name, "row") == 0)
        events->creations++;
    if (event == G_FILE_MONITOR_EVENT_DELETED && g_strcmp0(name, "gone") == 0)
        events->removals++;
}

static void dispatch_snapshot(Subscription *sub, const char *watched, const char *moved)
{
    g_autoptr(GMainContext) context = g_main_context_new();
    g_autoptr(GError) error = NULL;
    g_autoptr(GFile) directory = g_file_new_for_path(watched);
    g_main_context_push_thread_default(context);
    g_autoptr(GFileMonitor) monitor = g_file_monitor_directory(directory, 0, NULL, &error);
    g_assert_no_error(error);
    g_assert_nonnull(monitor);
    RowEvents events = {0};
    g_signal_connect(monitor, "changed", G_CALLBACK(count_rows), &events);
    sub->directory = directory;
    g_weak_ref_init(&sub->monitor, monitor);
    g_autoptr(GTask) task = g_task_new(NULL, NULL, delivered, sub);
    g_main_context_pop_thread_default(context);

    // Complete the v2 worker exchange while its callback is still queued.
    Additions *ready = poll_with_reply(sub, live_generation);
    g_assert_nonnull(ready);
    sub->pending = TRUE;
    g_task_return_pointer(task, ready, additions_free);
    g_assert_true(sub->pending);
    if (moved != NULL) {
        g_assert_cmpint(g_rename(watched, moved), ==, 0);
        g_assert_cmpint(mkdir(watched, 0700), ==, 0);
    }
    while (sub->pending)
        g_main_context_iteration(context, TRUE);
    g_assert_false(g_file_monitor_is_cancelled(monitor));
    g_assert_cmpuint(events.creations, ==, moved == NULL);
    g_assert_cmpuint(events.removals, ==, moved == NULL);
    g_assert_cmpint(sub->stopped, ==, moved != NULL);
    g_assert_cmpint(sub->revision, ==, moved != NULL ? 2 : 3);
    g_file_monitor_cancel(monitor);
    g_weak_ref_clear(&sub->monitor);
    g_clear_pointer(&sub->generation, g_free);
    g_clear_pointer(&sub->known, g_hash_table_unref);
}

int main(void)
{
    alarm(10);
    g_autoptr(GError) error = NULL;
    g_autofree char *mount = g_dir_make_tmp("storage-mount-id.XXXXXX", &error);
    g_assert_no_error(error);
    g_autofree char *endpoint = g_build_filename(mount, "control", NULL);
    g_autofree char *mount_hex = storage_hex_encode(mount);

    g_autoptr(GCredentials) peer = g_credentials_new();
    g_assert_true(peer_in_namespaces(peer));
    offset_time_namespace = TRUE;
    g_assert_false(peer_in_namespaces(peer));
    offset_time_namespace = FALSE;
    g_autofree char *ancestor_proc_status = g_strdup_printf(
        "Name:\tnative-probe\nNSpid:\t%ld\t%ld\n", (long)getpid(), (long)getpid());
    proc_status = ancestor_proc_status;
    g_assert_false(peer_in_namespaces(peer));
    proc_status = NULL;

    legacy_mount_ids = TRUE;
    g_assert_cmpuint(storage_cached_directory(mount, ".").mount_id, ==, 0);
    legacy_mount_ids = FALSE;

    // The same relative path may look valid by the time the worker runs.
    g_autofree char *nested = g_build_filename(mount, "nested", NULL);
    g_assert_cmpint(mkdir(nested, 0700), ==, 0);
    nested_directory_at_baseline = TRUE;
    g_assert_cmpuint(storage_cached_directory(mount, "nested").inode, ==, 0);
    nested_directory_at_baseline = FALSE;
    g_assert_cmpuint(storage_cached_directory(mount, "nested").mount_id, ==, 17);
    g_assert_cmpint(rmdir(nested), ==, 0);

    Subscription sub = {
        .mount = mount, .mount_hex = mount_hex, .relative = ".", .directory_hex = "2f",
        .endpoint = endpoint, .revision = 2, .identity = storage_cached_directory(mount, "."),
    };
    g_assert_cmpuint(baseline_opens, ==, 4);
    g_assert_cmpuint(sub.identity.mount_id, ==, 17);
    g_assert_cmpuint(sub.identity.inode, !=, 0);

    // Replaced before the first worker got any mount or cursor from the socket.
    resolved_mount = 18;
    g_assert_null(poll_once(&sub));
    g_assert_cmpuint(nonce_reads, ==, 0);
    resolved_mount = 17;

    // The socket looks healthy, but its generation belongs to another daemon.
    g_assert_null(poll_with_reply(&sub, old_generation));
    g_assert_cmpuint(nonce_reads, ==, 1);

    // Even a valid reply is discarded if the worker's recheck sees replacement.
    root_opens = 0;
    replacement_on_root_open = 18;
    g_assert_null(poll_with_reply(&sub, live_generation));
    resolved_mount = 17;
    replacement_on_root_open = 0;

    // A reply also needs the same root generation at the final check.
    root_opens = 0;
    change_generation_on_root_open = TRUE;
    g_assert_null(poll_with_reply(&sub, live_generation));
    resolved_generation = live_generation;
    change_generation_on_root_open = FALSE;

    Additions *valid = poll_with_reply(&sub, live_generation);
    g_assert_nonnull(valid);
    g_assert_cmpstr(valid->generation, ==, live_generation);
    g_assert_cmpint(valid->revision, ==, 3);
    g_assert_cmpuint(g_hash_table_size(valid->entries), ==, 1);
    g_assert_cmpstr(g_hash_table_lookup(valid->entries, "row"), ==, "regular");
    additions_free(valid);

    g_assert_cmpint(mkdir(nested, 0700), ==, 0);
    g_autofree char *moved = g_build_filename(mount, "moved", NULL);
    Subscription directory_sub = {
        .mount = mount, .mount_hex = mount_hex, .relative = "nested",
        .directory_hex = "2f6e6573746564", .endpoint = endpoint, .revision = 2,
        .identity = storage_cached_directory(mount, "nested"),
    };
    g_assert_cmpuint(directory_sub.identity.inode, !=, 0);
    guint before_request = nonce_reads;
    g_assert_cmpint(g_rename(nested, moved), ==, 0);
    g_assert_cmpint(mkdir(nested, 0700), ==, 0);
    g_assert_null(poll_once(&directory_sub));
    g_assert_cmpuint(nonce_reads, ==, before_request);
    g_assert_cmpint(rmdir(nested), ==, 0);
    g_assert_cmpint(g_rename(moved, nested), ==, 0);

    root_opens = 0;
    replace_directory_on_root_open = nested;
    move_destination = moved;
    g_assert_null(poll_with_reply(&directory_sub, live_generation));
    replace_directory_on_root_open = NULL;
    g_assert_cmpint(rmdir(nested), ==, 0);
    g_assert_cmpint(g_rename(moved, nested), ==, 0);

    Subscription initial = directory_sub;
    initial.revision = 0;
    initial.attached = 42;
    dispatch_snapshot(&initial, nested, NULL);
    dispatch_snapshot(&directory_sub, nested, moved);
    g_assert_cmpint(rmdir(moved), ==, 0);
    g_assert_cmpint(rmdir(nested), ==, 0);
    g_assert_cmpint(rmdir(mount), ==, 0);
    return 0;
}
