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

#include "nautilus_control.h"

#define MAX_NAME_BYTES 255
#define MAX_VIEW_NAMES 8192
#define MAX_RESPONSE_BYTES (5 * 1024 * 1024)
#define MAX_MONITORS 16
#define POLL_MS 500
#define GENERATION_XATTR "user.storage.desktop_generation"

#ifndef STATX_MNT_ID_UNIQUE
#define STATX_MNT_ID_UNIQUE 0x00004000U
#endif

typedef struct {
    gatomicrefcount refs;
    GWeakRef monitor;
    GFile *directory;
    char *mount;
    char *relative;
    char *mount_hex;
    char *directory_hex;
    char *endpoint;
    char *generation;
    gint64 revision;
    guint64 mount_id;
    gboolean pending;
    gboolean stopped;
    gboolean degraded;
    GHashTable *known;
} Subscription;

typedef struct {
    char *generation;
    gint64 revision;
    char *status;
    GHashTable *entries;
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
    g_clear_pointer(&sub->known, g_hash_table_unref);
    g_free(sub);
    g_atomic_int_add(&active_monitors, -1);
}

static void additions_free(gpointer data)
{
    Additions *additions = data;
    if (additions == NULL)
        return;
    g_free(additions->generation);
    g_free(additions->status);
    g_clear_pointer(&additions->entries, g_hash_table_unref);
    g_free(additions);
}

char *storage_hex_encode(const char *raw)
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
    JsonNode *cursor = json_object_get_member(object, "revision");
    if (status == NULL || generation == NULL ||
        strcmp(generation, mounted_generation) != 0 ||
        (sub->generation != NULL && strcmp(generation, sub->generation) != 0) ||
        cursor == NULL || json_node_get_value_type(cursor) != G_TYPE_INT64)
        return NULL;

    gint64 revision = json_node_get_int(cursor);
    if (revision < 0)
        return NULL;
    g_autoptr(GHashTable) entries = NULL;
    if (!strcmp(status, "ok")) {
        JsonNode *items = json_object_get_member(object, "entries");
        if (revision <= sub->revision || items == NULL || !JSON_NODE_HOLDS_ARRAY(items))
            return NULL;
        JsonArray *array = json_node_get_array(items);
        guint count = json_array_get_length(array);
        if (count > MAX_VIEW_NAMES)
            return NULL;
        entries = g_hash_table_new_full(g_str_hash, g_str_equal, g_free, g_free);
        for (guint index = 0; index < count; index++) {
            JsonNode *item = json_array_get_element(array, index);
            if (!JSON_NODE_HOLDS_ARRAY(item))
                return NULL;
            JsonArray *pair = json_node_get_array(item);
            if (json_array_get_length(pair) != 2)
                return NULL;
            g_autofree char *name = decode_name(json_string(json_array_get_element(pair, 0)));
            const char *marker = json_string(json_array_get_element(pair, 1));
            if (name == NULL || marker == NULL || strlen(marker) > 128 ||
                g_hash_table_contains(entries, name))
                return NULL;
            g_hash_table_insert(entries, g_steal_pointer(&name), g_strdup(marker));
        }
    } else if (strcmp(status, "pending") && strcmp(status, "unchanged") &&
               strcmp(status, "too-large") && strcmp(status, "generation-changed")) {
        return NULL;
    }

    Additions *additions = g_new0(Additions, 1);
    additions->generation = g_strdup(generation);
    additions->status = g_strdup(status);
    additions->revision = revision;
    additions->entries = g_steal_pointer(&entries);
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

static gboolean directory_in_root(int root, const char *relative, gboolean cached_only)
{
    struct open_how how = {
        .flags = O_PATH | O_DIRECTORY | O_CLOEXEC,
        .resolve = RESOLVE_NO_SYMLINKS | RESOLVE_NO_XDEV | RESOLVE_BENEATH |
                   (cached_only ? RESOLVE_CACHED : 0),
    };
    int directory = syscall(SYS_openat2, root, relative, &how, sizeof(how));
    if (directory < 0)
        return FALSE;
    close(directory);
    return TRUE;
}

guint64 storage_cached_mount_id(const char *mount, const char *relative)
{
    // The owning context may use cached path components and a mount ID.
    // No FUSE lookup, statfs or xattr belongs on this path.
    int root = open_root(mount, TRUE);
    if (root < 0)
        return 0;
    guint64 id = directory_in_root(root, relative, TRUE) ? root_mount_id(root) : 0;
    close(root);
    return id;
}

/* Worker-only: check the current root before resolving the directory. A
 * directory outside the selected instance must not acquire interest. */
static int open_current_root(const char *mount, const char *relative, guint64 mount_id)
{
    int root = open_root(mount, FALSE);
    if (root < 0)
        return -1;
    if (root_mount_id(root) == mount_id && directory_in_root(root, relative, FALSE))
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

gboolean storage_mount_generation(const char *mount, const char *relative, guint64 mount_id,
                                  char generation[GENERATION_BYTES + 1])
{
    int root = open_current_root(mount, relative, mount_id);
    if (root < 0)
        return FALSE;
    gboolean identified = mounted_generation(root, generation);
    close(root);
    return identified;
}

char *storage_control_frame(const char *endpoint, const char *request, gsize limit, gsize *length)
{
    g_autoptr(GSocketClient) client = g_socket_client_new();
    g_socket_client_set_enable_proxy(client, FALSE);
    g_socket_client_set_timeout(client, 1);
    g_autoptr(GSocketAddress) address = g_unix_socket_address_new(endpoint);
    g_autoptr(GSocketConnection) connection =
        g_socket_client_connect(client, G_SOCKET_CONNECTABLE(address), NULL, NULL);
    if (connection == NULL)
        return NULL;
    GSocket *socket = g_socket_connection_get_socket(connection);
    g_autoptr(GCredentials) peer = g_socket_get_credentials(socket, NULL);
    if (peer == NULL || g_credentials_get_unix_user(peer, NULL) != geteuid() ||
        !peer_in_namespaces(peer))
        return NULL;

    g_socket_set_blocking(socket, FALSE);
    gint64 deadline = g_get_monotonic_time() + G_TIME_SPAN_SECOND;
    gsize sent = 0;
    gsize request_length = strlen(request);
    while (sent < request_length && socket_ready(socket, G_IO_OUT, deadline)) {
        gssize written = g_socket_send(socket, request + sent, request_length - sent, NULL, NULL);
        if (written <= 0)
            return NULL;
        sent += written;
    }
    if (sent != request_length)
        return NULL;

    g_autoptr(GByteArray) frame = g_byte_array_sized_new(MIN(limit, 4096));
    while (frame->len < limit && socket_ready(socket, G_IO_IN, deadline)) {
        char buffer[4096];
        gsize available = MIN(sizeof(buffer), limit - frame->len);
        gssize count = g_socket_receive(socket, buffer, available, NULL, NULL);
        if (count <= 0)
            return NULL;
        char *lf = memchr(buffer, '\n', count);
        g_byte_array_append(frame, (guint8 *)buffer, lf != NULL ? lf - buffer : count);
        if (lf != NULL) {
            *length = frame->len;
            return (char *)g_byte_array_free(g_steal_pointer(&frame), FALSE);
        }
    }
    return NULL;
}

static Additions *request_additions(const Subscription *sub, const char *generation)
{
    g_autofree char *request =
        g_strdup_printf("{\"command\":\"desktop.changes.v2\",\"mount_hex\":\"%s\","
                        "\"directory_hex\":\"%s\",\"generation\":\"%s\","
                        "\"revision\":%" G_GINT64_FORMAT "}\n",
                        sub->mount_hex, sub->directory_hex, generation, sub->revision);
    gsize length;
    g_autofree char *frame = storage_control_frame(sub->endpoint, request, MAX_RESPONSE_BYTES, &length);
    return frame != NULL ? parse_additions(frame, length, sub, generation) : NULL;
}

static void worker(GTask *task, gpointer source, gpointer data, GCancellable *cancellable)
{
    (void)source;
    (void)cancellable;
    const Subscription *sub = data;
    Additions *additions = NULL;
    char generation[GENERATION_BYTES + 1];
    gboolean identified = storage_mount_generation(
        sub->mount, sub->relative, sub->mount_id, generation);
    if (identified && (sub->generation == NULL || !strcmp(generation, sub->generation))) {
        additions = request_additions(sub, generation);
        if (additions != NULL) {
            char current_generation[GENERATION_BYTES + 1];
            gboolean same_mount = storage_mount_generation(
                sub->mount, sub->relative, sub->mount_id, current_generation);
            if (!same_mount || strcmp(current_generation, generation) != 0)
                g_clear_pointer(&additions, additions_free);
        }
    }
    g_task_return_pointer(task, additions, additions_free);
}

static void emit_child(Subscription *sub, GFileMonitor *monitor, const char *name,
                       GFileMonitorEvent event)
{
    if (!g_file_monitor_is_cancelled(monitor)) {
        g_autoptr(GFile) child = g_file_get_child(sub->directory, name);
        g_file_monitor_emit_event(monitor, child, NULL, event);
    }
}

static void reconcile(Subscription *sub, GFileMonitor *monitor, GHashTable *entries)
{
    GHashTableIter iter;
    gpointer name, marker;
    if (sub->known != NULL) {
        g_hash_table_iter_init(&iter, sub->known);
        while (g_hash_table_iter_next(&iter, &name, NULL)) {
            if (!g_hash_table_contains(entries, name))
                emit_child(sub, monitor, name, G_FILE_MONITOR_EVENT_DELETED);
        }
    }
    g_hash_table_iter_init(&iter, entries);
    while (g_hash_table_iter_next(&iter, &name, &marker)) {
        const char *previous = sub->known != NULL ? g_hash_table_lookup(sub->known, name) : NULL;
        if (previous == NULL) {
            emit_child(sub, monitor, name, G_FILE_MONITOR_EVENT_CREATED);
        } else if (strcmp(previous, marker)) {
            glong before = g_ascii_strtoll(previous, NULL, 10) & S_IFMT;
            glong after = g_ascii_strtoll(marker, NULL, 10) & S_IFMT;
            if (before && after && before != after) {
                emit_child(sub, monitor, name, G_FILE_MONITOR_EVENT_DELETED);
                emit_child(sub, monitor, name, G_FILE_MONITOR_EVENT_CREATED);
            } else {
                emit_child(sub, monitor, name, G_FILE_MONITOR_EVENT_ATTRIBUTE_CHANGED);
                emit_child(sub, monitor, name, G_FILE_MONITOR_EVENT_CHANGES_DONE_HINT);
            }
        }
    }
    g_clear_pointer(&sub->known, g_hash_table_unref);
    sub->known = g_hash_table_ref(entries);
}

static void delivered(GObject *source, GAsyncResult *result, gpointer data)
{
    (void)source;
    Subscription *sub = data;
    Additions *additions = g_task_propagate_pointer(G_TASK(result), NULL);
    g_autoptr(GFileMonitor) monitor = g_weak_ref_get(&sub->monitor);
    if (monitor != NULL && !g_file_monitor_is_cancelled(monitor)) {
        if (additions == NULL || !strcmp(additions->status, "too-large")) {
            if (!sub->degraded)
                g_warning("Storage desktop view is unavailable or exceeds the reconciliation limit");
            sub->degraded = TRUE;
        } else if (!strcmp(additions->status, "generation-changed")) {
            sub->stopped = TRUE;
        } else {
            sub->degraded = FALSE;
            if (sub->generation == NULL)
                sub->generation = g_strdup(additions->generation);
            if (additions->entries != NULL) {
                reconcile(sub, monitor, additions->entries);
                sub->revision = additions->revision;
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
    storage_observe_reload(bridge_mount, bridge_socket);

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

    guint64 id = 0;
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
            id = storage_cached_mount_id(mount, relative);
            if (id == 0)
                g_warning("Storage desktop additions stopped: could not verify the directory and unique baseline mount ID");
        }
    }

    GFileMonitor *monitor = ((MonitorDirectory)symbol)(file, flags, cancellable, error);
    if (monitor == NULL || id == 0)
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
    sub->mount_hex = storage_hex_encode(mount);
    sub->directory_hex = storage_hex_encode(virtual_path);
    sub->endpoint = g_strdup(socket);
    sub->mount_id = id;
    GSource *poll = g_timeout_source_new(POLL_MS);
    g_source_set_callback(poll, poll_subscription, sub, subscription_unref);
    g_autoptr(GMainContext) context = g_main_context_ref_thread_default();
    g_source_attach(poll, context);
    g_source_unref(poll);
    return monitor;
}
