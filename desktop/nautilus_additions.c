/* Experimental Linux interposer for Nautilus's native directory monitor. */
#define _GNU_SOURCE
#include <dlfcn.h>
#include <fcntl.h>
#include <linux/magic.h>
#include <linux/openat2.h>
#include <sys/stat.h>
#include <sys/statfs.h>
#include <sys/syscall.h>
#include <sys/xattr.h>
#include <gio/gio.h>
#include <json-glib/json-glib.h>
#include <string.h>
#include <unistd.h>

#define MAX_PATH_BYTES 768
#define MAX_NAME_BYTES 255
#define MAX_ADDITIONS 128
#define MAX_RESPONSE_BYTES 67584
#define MAX_MONITORS 16
#define POLL_MS 500
#define GENERATION_BYTES 32
#define GENERATION_XATTR "user.storage.desktop_generation"

#ifndef STATX_MNT_ID_UNIQUE
#define STATX_MNT_ID_UNIQUE 0x00004000U
#endif

typedef struct {
    guint64 mount_id;
    guint64 inode;
} DirectoryIdentity;

typedef struct {
    gatomicrefcount refs;
    GWeakRef monitor;
    GFile *directory;
    char *mount;
    char *relative;
    char *mount_hex;
    char *directory_hex;
    char *endpoint;
    gint64 attached;
    char *generation;
    gint64 through;
    DirectoryIdentity identity;
    gboolean pending;
    gboolean stopped;
} Subscription;

typedef struct {
    char *generation;
    gint64 through;
    GPtrArray *names;
} Additions;

static gint active_monitors;

static void subscription_unref(gpointer data)
{
    Subscription *sub = data;
    if (!g_atomic_ref_count_dec(&sub->refs))
        return;
    g_weak_ref_clear(&sub->monitor);
    g_object_unref(sub->directory);
    g_free(sub->mount);
    g_free(sub->relative);
    g_free(sub->mount_hex);
    g_free(sub->directory_hex);
    g_free(sub->endpoint);
    g_free(sub->generation);
    g_free(sub);
    g_atomic_int_add(&active_monitors, -1);
}

static void additions_free(gpointer data)
{
    Additions *additions = data;
    if (additions == NULL)
        return;
    g_free(additions->generation);
    g_ptr_array_unref(additions->names);
    g_free(additions);
}

static char *hex_encode(const char *raw)
{
    static const char alphabet[] = "0123456789abcdef";
    gsize length = strlen(raw);
    char *hex = g_malloc(2 * length + 1);
    for (gsize pos = 0; pos < length; pos++) {
        guint8 byte = (guint8)raw[pos];
        hex[2 * pos] = alphabet[byte >> 4];
        hex[2 * pos + 1] = alphabet[byte & 15];
    }
    hex[2 * length] = '\0';
    return hex;
}

static char *decode_name(const char *hex)
{
    if (hex == NULL)
        return NULL;
    gsize length = strlen(hex);
    if (length == 0 || length > 2 * MAX_NAME_BYTES || length % 2 != 0)
        return NULL;
    g_autofree char *name = g_malloc(length / 2 + 1);
    for (gsize pos = 0; pos < length; pos += 2) {
        int high = g_ascii_xdigit_value(hex[pos]);
        int low = g_ascii_xdigit_value(hex[pos + 1]);
        if (high < 0 || low < 0)
            return NULL;
        char byte = (char)(16 * high + low);
        if (byte == '\0' || byte == '/')
            return NULL;
        name[pos / 2] = byte;
    }
    name[length / 2] = '\0';
    if (!strcmp(name, ".") || !strcmp(name, ".."))
        return NULL;
    return g_steal_pointer(&name);
}

static const char *json_string(JsonNode *node)
{
    return node != NULL && json_node_get_value_type(node) == G_TYPE_STRING
           ? json_node_get_string(node) : NULL;
}

static Additions *parse_additions(const char *frame, gsize length, const Subscription *sub,
                                  const char *mounted_generation)
{
    g_autoptr(JsonParser) parser = json_parser_new();
    if (!json_parser_load_from_data(parser, frame, length, NULL))
        return NULL;
    JsonNode *root = json_parser_get_root(parser);
    if (root == NULL || !JSON_NODE_HOLDS_OBJECT(root))
        return NULL;
    JsonObject *object = json_node_get_object(root);
    const char *status = json_string(json_object_get_member(object, "status"));
    const char *generation = json_string(json_object_get_member(object, "generation"));
    JsonNode *cursor = json_object_get_member(object, "through");
    JsonNode *items = json_object_get_member(object, "added");
    if (g_strcmp0(status, "ok") != 0 || generation == NULL ||
        strcmp(generation, mounted_generation) != 0 ||
        (sub->generation != NULL && strcmp(generation, sub->generation) != 0) ||
        cursor == NULL || json_node_get_value_type(cursor) != G_TYPE_INT64 ||
        items == NULL || !JSON_NODE_HOLDS_ARRAY(items))
        return NULL;

    gint64 through = json_node_get_int(cursor);
    JsonArray *array = json_node_get_array(items);
    guint count = json_array_get_length(array);
    if (through < sub->through || count > MAX_ADDITIONS ||
        count > (guint64)(through - sub->through))
        return NULL;

    g_autoptr(GPtrArray) names = g_ptr_array_new_with_free_func(g_free);
    for (guint index = 0; index < count; index++) {
        char *name = decode_name(json_string(json_array_get_element(array, index)));
        if (name == NULL)
            return NULL;
        g_ptr_array_add(names, name);
    }
    Additions *additions = g_new0(Additions, 1);
    additions->generation = g_strdup(generation);
    additions->through = through;
    additions->names = g_steal_pointer(&names);
    return additions;
}

static gboolean socket_ready(GSocket *socket, GIOCondition mode, gint64 deadline)
{
    gint64 remaining = deadline - g_get_monotonic_time();
    return remaining > 0 &&
           g_socket_condition_timed_wait(socket, mode, remaining, NULL, NULL);
}

static int open_root(const char *mount, gboolean cached_only)
{
    struct open_how how = {
        .flags = O_PATH | O_DIRECTORY | O_CLOEXEC,
        .resolve = RESOLVE_NO_SYMLINKS | (cached_only ? RESOLVE_CACHED : 0),
    };
    return syscall(SYS_openat2, AT_FDCWD, mount, &how, sizeof(how));
}

static guint64 root_mount_id(int root)
{
    struct statx info;
    // Legacy mount IDs can be recycled before the first worker poll.
    if (statx(root, "", AT_EMPTY_PATH | AT_STATX_DONT_SYNC, STATX_MNT_ID_UNIQUE, &info) != 0 ||
        !(info.stx_mask & STATX_MNT_ID_UNIQUE))
        return 0;
    return info.stx_mnt_id;
}

static guint64 directory_inode(int root, const char *relative, gboolean cached_only)
{
    struct open_how how = {
        .flags = O_PATH | O_DIRECTORY | O_CLOEXEC,
        .resolve = RESOLVE_NO_SYMLINKS | RESOLVE_NO_XDEV | RESOLVE_BENEATH |
                   (cached_only ? RESOLVE_CACHED : 0),
    };
    int directory = syscall(SYS_openat2, root, relative, &how, sizeof(how));
    if (directory < 0)
        return 0;
    // Read the inode from the contained descriptor without asking FUSE
    // to refresh its attributes.
    struct statx info;
    gboolean known = statx(directory, "", AT_EMPTY_PATH | AT_STATX_DONT_SYNC, STATX_INO, &info) == 0 &&
                     (info.stx_mask & STATX_INO);
    close(directory);
    return known ? info.stx_ino : 0;
}

static DirectoryIdentity cached_directory_identity(const char *mount, const char *relative)
{
    // The owning context may use cached path components and inode attributes.
    // No FUSE lookup, statfs or xattr belongs on this path.
    int root = open_root(mount, TRUE);
    if (root < 0)
        return (DirectoryIdentity){0};
    DirectoryIdentity identity = { .mount_id = root_mount_id(root) };
    if (identity.mount_id != 0)
        identity.inode = directory_inode(root, relative, TRUE);
    close(root);
    return identity;
}

/* Worker-only: the original directory must still occupy the relative path
 * on the original mount, including after the socket reply. */
static int open_current_root(const Subscription *sub)
{
    int root = open_root(sub->mount, FALSE);
    if (root < 0)
        return -1;
    if (root_mount_id(root) == sub->identity.mount_id &&
        directory_inode(root, sub->relative, FALSE) == sub->identity.inode)
        return root;
    close(root);
    return -1;
}

static gboolean mounted_generation(int root, char generation[GENERATION_BYTES + 1])
{
    struct statfs fs;
    if (fstatfs(root, &fs) != 0 || fs.f_type != FUSE_SUPER_MAGIC)
        return FALSE;

    // getxattr follows this procfs magic link to the fd's mount, even if
    // another filesystem has meanwhile appeared at the configured path.
    char path[64];
    g_snprintf(path, sizeof(path), "/proc/self/fd/%d", root);
    if (getxattr(path, GENERATION_XATTR, generation, GENERATION_BYTES) != GENERATION_BYTES)
        return FALSE;
    generation[GENERATION_BYTES] = '\0';
    return strspn(generation, "0123456789abcdef") == GENERATION_BYTES;
}

static gboolean same_namespace(pid_t pid, const char *name)
{
    char self[64], other[64];
    g_snprintf(self, sizeof(self), "/proc/self/ns/%s", name);
    g_snprintf(other, sizeof(other), "/proc/%ld/ns/%s", (long)pid, name);
    struct stat ours, theirs;
    return stat(self, &ours) == 0 && stat(other, &theirs) == 0 &&
           ours.st_dev == theirs.st_dev && ours.st_ino == theirs.st_ino;
}

static gboolean procfs_uses_local_pids(void)
{
    g_autofree char *status = NULL;
    if (!g_file_get_contents("/proc/self/status", &status, NULL, NULL))
        return FALSE;
    const char *label = "\nNSpid:";
    const char *values = strstr(status, label);
    if (values == NULL)
        return FALSE;
    values += strlen(label);
    const char *end = strchr(values, '\n');
    if (end == NULL)
        return FALSE;
    g_autofree char *line = g_strndup(values, end - values);
    char *tail;
    gint64 local = g_ascii_strtoll(line, &tail, 10);
    // Multiple IDs mean that procfs sees an ancestor PID namespace.
    return tail != line && local == getpid() && g_strstrip(tail)[0] == '\0';
}

static gboolean peer_in_namespaces(GCredentials *peer)
{
    pid_t pid = g_credentials_get_unix_pid(peer, NULL);
    // SO_PEERCRED reports a PID relative to the calling process.
    if (pid <= 0 || !procfs_uses_local_pids())
        return FALSE;
    // A shared mount namespace does not make monotonic times comparable.
    return same_namespace(pid, "mnt") && same_namespace(pid, "time");
}

static Additions *request_additions(const Subscription *sub, const char *generation)
{
    g_autoptr(GSocketClient) client = g_socket_client_new();
    g_socket_client_set_enable_proxy(client, FALSE);
    g_socket_client_set_timeout(client, 1);
    g_autoptr(GSocketAddress) address = g_unix_socket_address_new(sub->endpoint);
    g_autoptr(GSocketConnection) connection =
        g_socket_client_connect(client, G_SOCKET_CONNECTABLE(address), NULL, NULL);
    if (connection == NULL)
        return NULL;
    GSocket *socket = g_socket_connection_get_socket(connection);
    g_autoptr(GCredentials) peer = g_socket_get_credentials(socket, NULL);
    if (peer == NULL || g_credentials_get_unix_user(peer, NULL) != geteuid() ||
        !peer_in_namespaces(peer))
        return NULL;

    g_autofree char *cursor = sub->generation == NULL
        ? g_strdup_printf("\"since_us\":%" G_GINT64_FORMAT, sub->attached)
        : g_strdup_printf("\"generation\":\"%s\",\"after\":%" G_GINT64_FORMAT,
                          sub->generation, sub->through);
    g_autofree char *request =
        g_strdup_printf("{\"command\":\"desktop.additions.v1\",\"mount_hex\":\"%s\","
                        "\"directory_hex\":\"%s\",%s}\n",
                        sub->mount_hex, sub->directory_hex, cursor);
    g_socket_set_blocking(socket, FALSE);
    gint64 deadline = g_get_monotonic_time() + G_TIME_SPAN_SECOND;
    gsize sent = 0;
    gsize length = strlen(request);
    while (sent < length && socket_ready(socket, G_IO_OUT, deadline)) {
        gssize written = g_socket_send(socket, request + sent, length - sent, NULL, NULL);
        if (written <= 0)
            return NULL;
        sent += written;
    }
    if (sent != length)
        return NULL;

    g_autofree char *frame = g_malloc(MAX_RESPONSE_BYTES);
    gsize received = 0;
    while (received < MAX_RESPONSE_BYTES && socket_ready(socket, G_IO_IN, deadline)) {
        gssize count = g_socket_receive(socket, frame + received,
                                        MAX_RESPONSE_BYTES - received, NULL, NULL);
        if (count <= 0)
            return NULL;
        char *lf = memchr(frame + received, '\n', count);
        if (lf != NULL)
            return parse_additions(frame, lf - frame, sub, generation);
        received += count;
    }
    return NULL;
}

static void worker(GTask *task, gpointer source, gpointer data, GCancellable *cancellable)
{
    (void)source;
    (void)cancellable;
    const Subscription *sub = data;
    Additions *additions = NULL;
    int root = open_current_root(sub);
    if (root >= 0) {
        char generation[GENERATION_BYTES + 1];
        gboolean identified = mounted_generation(root, generation);
        // Do not pin the mount while waiting for a socket reply.
        close(root);
        if (identified && (sub->generation == NULL || !strcmp(generation, sub->generation))) {
            additions = request_additions(sub, generation);
            if (additions != NULL) {
                char current_generation[GENERATION_BYTES + 1];
                root = open_current_root(sub);
                gboolean same_mount = root >= 0 && mounted_generation(root, current_generation)
                                      && !strcmp(current_generation, generation);
                if (root >= 0)
                    close(root);
                if (!same_mount)
                    g_clear_pointer(&additions, additions_free);
            }
        }
    }
    g_task_return_pointer(task, additions, additions_free);
}

static void delivered(GObject *source, GAsyncResult *result, gpointer data)
{
    (void)source;
    Subscription *sub = data;
    Additions *additions = g_task_propagate_pointer(G_TASK(result), NULL);
    g_autoptr(GFileMonitor) monitor = g_weak_ref_get(&sub->monitor);
    if (monitor != NULL && !g_file_monitor_is_cancelled(monitor)) {
        if (additions == NULL) {
            sub->stopped = TRUE;
            g_warning("Storage desktop additions stopped: reconnect or delivery gap; reopen the directory");
        } else {
            g_free(sub->generation);
            sub->generation = g_strdup(additions->generation);
            sub->through = additions->through;
            for (guint index = 0; index < additions->names->len; index++) {
                if (g_file_monitor_is_cancelled(monitor))
                    break;
                const char *name = g_ptr_array_index(additions->names, index);
                g_autoptr(GFile) child = g_file_get_child(sub->directory, name);
                // The path can change while the reply is queued or inside
                // a handler for an earlier row. Never block this context
                // on FUSE to establish the identity for a notification.
                DirectoryIdentity current = cached_directory_identity(sub->mount, sub->relative);
                if (current.mount_id != sub->identity.mount_id || current.inode != sub->identity.inode) {
                    sub->stopped = TRUE;
                    g_warning("Storage desktop additions stopped: directory identity changed or is no longer cached");
                    break;
                }
                g_file_monitor_emit_event(monitor, child, NULL, G_FILE_MONITOR_EVENT_CREATED);
            }
        }
    }
    additions_free(additions);
    sub->pending = FALSE;
}

static gboolean poll_subscription(gpointer data)
{
    Subscription *sub = data;
    g_autoptr(GFileMonitor) monitor = g_weak_ref_get(&sub->monitor);
    if (sub->stopped || monitor == NULL || g_file_monitor_is_cancelled(monitor))
        return G_SOURCE_REMOVE;
    if (!sub->pending) {
        sub->pending = TRUE;
        GMainContext *context = g_source_get_context(g_main_current_source());
        g_main_context_push_thread_default(context);
        g_autoptr(GTask) task = g_task_new(NULL, NULL, delivered, sub);
        g_main_context_pop_thread_default(context);
        g_atomic_ref_count_inc(&sub->refs);
        g_task_set_task_data(task, sub, subscription_unref);
        g_task_run_in_thread(task, worker);
    }
    return G_SOURCE_CONTINUE;
}

static char *bridge_mount;
static char *bridge_socket;

static gboolean has_loader_substitution(const char *path)
{
    static const char *const tokens[] = { "ORIGIN", "LIB", "PLATFORM" };

    // glibc expands only these tokens. Unbraced names end at a
    // non-identifier character; other dollar signs are literal.
    for (const char *dollar = strchr(path, '$'); dollar != NULL;
         dollar = strchr(dollar + 1, '$')) {
        gboolean braced = dollar[1] == '{';
        const char *name = dollar + (braced ? 2 : 1);
        for (gsize i = 0; i < G_N_ELEMENTS(tokens); i++) {
            if (!g_str_has_prefix(name, tokens[i]))
                continue;
            char next = name[strlen(tokens[i])];
            if (braced ? next == '}' : !g_ascii_isalnum(next) && next != '_')
                return TRUE;
        }
    }
    return FALSE;
}

static void __attribute__((constructor)) initialize_bridge(void)
{
    g_autofree char *exe = g_file_read_link("/proc/self/exe", NULL);
    g_autofree char *name = exe != NULL ? g_path_get_basename(exe) : NULL;
    if (g_strcmp0(name, "nautilus") != 0)
        return;

    // Capture settings before Nautilus starts. Other preload constructors must not
    // race environment access from their own threads.
    bridge_mount = g_strdup(g_getenv("STORAGE_NAUTILUS_MOUNT"));
    bridge_socket = g_strdup(g_getenv("STORAGE_NAUTILUS_SOCKET"));
    g_unsetenv("STORAGE_NAUTILUS_MOUNT");
    g_unsetenv("STORAGE_NAUTILUS_SOCKET");

    const char *preload = g_getenv("LD_PRELOAD");
    Dl_info self;
    if (preload == NULL || !dladdr(&bridge_mount, &self) || self.dli_fname == NULL)
        return;

    // Match the loaded object, including filesystem aliases, without using its basename.
    struct stat image;
    gboolean have_image = stat(self.dli_fname, &image) == 0;
    g_autofree char *entries = g_strdup(preload);
    g_autoptr(GString) kept = g_string_new(NULL);
    gboolean removed = FALSE;
    gboolean has_other_entry = FALSE;
    // Drop the separator after a removed token, or the one before it if
    // the token is last. Preserve the rest of the caller's list verbatim.
    for (char *next = entries; next != NULL;) {
        char *entry = next;
        next = strpbrk(entry, " :");
        char separator = next != NULL ? *next : '\0';
        if (next != NULL)
            *next++ = '\0';
        struct stat candidate;
        if (!has_loader_substitution(entry) &&
            (strcmp(entry, self.dli_fname) == 0 ||
             (have_image && strchr(entry, '/') != NULL && stat(entry, &candidate) == 0 &&
              image.st_dev == candidate.st_dev && image.st_ino == candidate.st_ino))) {
            removed = TRUE;
            if (separator == '\0' && kept->len != 0)
                g_string_truncate(kept, kept->len - 1);
            continue;
        }
        g_string_append(kept, entry);
        if (separator != '\0')
            g_string_append_c(kept, separator);
        has_other_entry |= *entry != '\0';
    }
    if (removed) {
        if (!has_other_entry)
            g_unsetenv("LD_PRELOAD");
        else if (!g_setenv("LD_PRELOAD", kept->str, TRUE))
            g_warning("Storage desktop additions could not update LD_PRELOAD");
    }
}

GFileMonitor *g_file_monitor_directory(GFile *file, GFileMonitorFlags flags,
                                       GCancellable *cancellable, GError **error)
{
    typedef GFileMonitor *(*MonitorDirectory)(GFile *, GFileMonitorFlags,
                                               GCancellable *, GError **);
    static gsize symbol = 0;
    if (g_once_init_enter(&symbol)) {
        MonitorDirectory delegate = (MonitorDirectory)dlsym(RTLD_NEXT, "g_file_monitor_directory");
        if (delegate == NULL)
            g_error("Storage desktop additions could not find the native GIO monitor");
        g_once_init_leave(&symbol, (gsize)delegate);
    }

    const char *mount = bridge_mount;
    const char *socket = bridge_socket;
    g_autofree char *path = NULL;
    gsize base = 0;
    if (mount != NULL && socket != NULL && g_file_is_native(file)) {
        path = g_file_get_path(file);
        base = strlen(mount);
    }

    DirectoryIdentity identity = {0};
    gint64 attached = g_get_monotonic_time();
    const char *relative = NULL;
    const char *virtual_path = NULL;
    if (path != NULL && mount[0] == '/' && base >= 2 && g_str_has_prefix(path, mount) &&
        (path[base] == '/' || path[base] == '\0')) {
        virtual_path = path[base] == '\0' ? "/" : path + base;
        relative = virtual_path[1] == '\0' ? "." : virtual_path + 1;
        if (base > MAX_PATH_BYTES || strlen(virtual_path) > MAX_PATH_BYTES ||
            socket[0] != '/' || strlen(socket) > 107) {
            g_warning("Storage desktop additions stopped: mount, directory or endpoint exceeds supported limits");
        } else {
            identity = cached_directory_identity(mount, relative);
            if (identity.mount_id == 0 || identity.inode == 0)
                g_warning("Storage desktop additions stopped: could not verify the baseline directory identity");
        }
    }

    GFileMonitor *monitor = ((MonitorDirectory)symbol)(file, flags, cancellable, error);
    if (monitor == NULL || identity.mount_id == 0 || identity.inode == 0)
        return monitor;
    if (g_atomic_int_add(&active_monitors, 1) >= MAX_MONITORS) {
        g_atomic_int_add(&active_monitors, -1);
        g_warning("Storage desktop additions stopped: too many active monitors");
        return monitor;
    }

    Subscription *sub = g_new0(Subscription, 1);
    g_atomic_ref_count_init(&sub->refs);
    g_weak_ref_init(&sub->monitor, monitor);
    sub->directory = g_object_ref(file);
    sub->mount = g_strdup(mount);
    sub->relative = g_strdup(relative);
    sub->mount_hex = hex_encode(mount);
    sub->directory_hex = hex_encode(virtual_path);
    sub->endpoint = g_strdup(socket);
    sub->attached = attached;
    sub->identity = identity;
    GSource *poll = g_timeout_source_new(POLL_MS);
    g_source_set_callback(poll, poll_subscription, sub, subscription_unref);
    g_autoptr(GMainContext) context = g_main_context_ref_thread_default();
    g_source_attach(poll, context);
    g_source_unref(poll);
    return monitor;
}
