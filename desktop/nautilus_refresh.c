/* Observe Nautilus Reload through the window's GTK action map. */
#include <dlfcn.h>
#include <json-glib/json-glib.h>
#include <string.h>

#include "nautilus_control.h"

#define GESTURE_WINDOW (5 * G_TIME_SPAN_SECOND)
#define REFRESH_DEADLINE (75 * G_TIME_SPAN_SECOND)
#define MAX_CLIENT_REFRESHES 4

typedef struct {
    GWeakRef slot;
    gulong location_handler;
    GSimpleAction *action;
    gulong activate_handler;
    GFile *directory;
    guint64 view;
    gint64 first;
    gint64 second;
    gboolean pending;
    gboolean replaying;
} WindowRefresh;

typedef struct {
    GWeakRef window;
    guint64 view;
    StorageDirectoryIdentity identity;
    char *relative;
    gint64 gesture_at;
} Refresh;

static const char *refresh_mount;
static const char *refresh_endpoint;
static guint active_refreshes;
static const char state_key[] = "storage-explicit-refresh";
static const char slot_reload_key[] = "storage-slot-reload-action";

static void reload_activated(GSimpleAction *action, GVariant *parameter, GObject *window);

static void release_slot(WindowRefresh *state)
{
    g_autoptr(GObject) slot = g_weak_ref_get(&state->slot);
    if (slot != NULL && state->location_handler != 0 &&
        g_signal_handler_is_connected(slot, state->location_handler))
        g_signal_handler_disconnect(slot, state->location_handler);
    state->location_handler = 0;
    if (state->action != NULL) {
        if (g_signal_handler_is_connected(state->action, state->activate_handler))
            g_signal_handler_disconnect(state->action, state->activate_handler);
        g_clear_object(&state->action);
    }
}

static void window_refresh_free(gpointer data)
{
    WindowRefresh *state = data;
    release_slot(state);
    g_weak_ref_clear(&state->slot);
    g_clear_object(&state->directory);
    g_free(state);
}

static void refresh_free(gpointer data)
{
    Refresh *refresh = data;
    g_weak_ref_clear(&refresh->window);
    g_free(refresh->relative);
    g_free(refresh);
}

static gboolean readable_property(GObject *object, const char *name, GType type)
{
    GParamSpec *property = g_object_class_find_property(G_OBJECT_GET_CLASS(object), name);
    return property != NULL && (property->flags & G_PARAM_READABLE) &&
           g_type_is_a(G_PARAM_SPEC_VALUE_TYPE(property), type);
}

static GSimpleAction *reload_action(GActionGroup *group)
{
    if (!G_IS_ACTION_MAP(group))
        return NULL;
    GAction *action = g_action_map_lookup_action(G_ACTION_MAP(group), "reload");
    return G_IS_SIMPLE_ACTION(action) && g_action_get_parameter_type(action) == NULL
           ? G_SIMPLE_ACTION(action) : NULL;
}

/* Nautilus 50 registers Reload in the tab's action group. GTK4 exposes
 * group registration but no getter for a widget's installed group.
 * Observe that registration through the public GTK symbol, then connect
 * to the same GAction activation signal used for older window actions. */
typedef struct _GtkWidget GtkWidget;

void gtk_widget_insert_action_group(GtkWidget *widget, const char *name, GActionGroup *group)
{
    typedef void (*InsertActionGroup)(GtkWidget *, const char *, GActionGroup *);
    static gsize symbol;
    if (g_once_init_enter(&symbol)) {
        InsertActionGroup delegate = (InsertActionGroup)dlsym(RTLD_NEXT, "gtk_widget_insert_action_group");
        if (delegate == NULL)
            g_error("Storage server refresh could not find the native GTK action registration");
        g_once_init_leave(&symbol, (gsize)delegate);
    }
    ((InsertActionGroup)symbol)(widget, name, group);
    if (refresh_mount == NULL || g_strcmp0(name, "slot") != 0 ||
        !readable_property(G_OBJECT(widget), "location", G_TYPE_FILE))
        return;
    GSimpleAction *action = reload_action(group);
    g_object_set_data_full(G_OBJECT(widget), slot_reload_key,
                           action != NULL ? g_object_ref(action) : NULL, g_object_unref);
}

static gboolean same_directory(GFile *left, GFile *right)
{
    return left == right || (left != NULL && right != NULL && g_file_equal(left, right));
}

static void reset_view(WindowRefresh *state)
{
    state->view++;
    state->first = 0;
    state->second = 0;
    state->pending = FALSE;
}

static void location_changed(GObject *slot, GParamSpec *property, GObject *window)
{
    (void)property;
    WindowRefresh *state = g_object_get_data(window, state_key);
    g_autoptr(GFile) directory = NULL;
    g_object_get(slot, "location", &directory, NULL);
    if (!same_directory(state->directory, directory)) {
        reset_view(state);
        g_set_object(&state->directory, directory);
    }
}

static void slot_changed(GObject *window, GParamSpec *property, gpointer unused)
{
    (void)property;
    (void)unused;
    WindowRefresh *state = g_object_get_data(window, state_key);
    g_autoptr(GObject) previous = g_weak_ref_get(&state->slot);
    g_autoptr(GObject) slot = NULL;
    g_object_get(window, "active-slot", &slot, NULL);
    if (previous == slot)
        return;
    release_slot(state);
    g_weak_ref_set(&state->slot, slot);
    reset_view(state);
    g_clear_object(&state->directory);
    if (slot == NULL)
        return;
    if (!readable_property(slot, "location", G_TYPE_FILE)) {
        g_warning("Storage server refresh requires a readable Nautilus tab location");
        return;
    }
    state->location_handler = g_signal_connect_object(
        slot, "notify::location", G_CALLBACK(location_changed), window, 0);
    location_changed(slot, NULL, window);
    GSimpleAction *action = g_object_get_data(slot, slot_reload_key);
    if (action == NULL)
        action = reload_action(G_ACTION_GROUP(window));
    if (action == NULL) {
        g_warning("Storage server refresh could not observe Nautilus Reload");
        return;
    }
    state->action = g_object_ref(action);
    state->activate_handler = g_signal_connect_object(
        action, "activate", G_CALLBACK(reload_activated), window, G_CONNECT_AFTER);
}

static const char *response_string(JsonObject *object, const char *key)
{
    JsonNode *value = json_object_get_member(object, key);
    return value != NULL && json_node_get_value_type(value) == G_TYPE_STRING
           ? json_node_get_string(value) : NULL;
}

static gboolean valid_id(const char *id)
{
    return id != NULL && strlen(id) == 32 && strspn(id, "0123456789abcdef") == 32;
}

static gboolean request_refresh(const Refresh *refresh)
{
    const char *relative = refresh->relative;
    const char *directory = relative[1] ? relative + 1 : ".";
    g_autofree char *mount_hex = storage_hex_encode(refresh_mount);
    g_autofree char *folder_hex = storage_hex_encode(relative);
    g_autofree char *id = NULL;
    char generation[GENERATION_BYTES + 1] = {0};
    gint64 deadline = g_get_monotonic_time() + REFRESH_DEADLINE;
    do {
        char current[GENERATION_BYTES + 1];
        if (!storage_mount_generation(refresh_mount, directory, refresh->identity, current))
            return FALSE;
        if (generation[0] == '\0')
            g_strlcpy(generation, current, sizeof(generation));
        else if (strcmp(generation, current) != 0)
            return FALSE;
        g_autofree char *cursor = id == NULL
            ? g_strdup_printf("\"since_us\":%" G_GINT64_FORMAT, refresh->gesture_at)
            : g_strdup_printf("\"id\":\"%s\"", id);
        g_autofree char *request =
            g_strdup_printf("{\"command\":\"desktop.refresh.v1\",\"mount_hex\":\"%s\","
                            "\"directory_hex\":\"%s\",\"mount_generation\":\"%s\",%s}\n",
                            mount_hex, folder_hex, generation, cursor);
        gsize length;
        g_autofree char *frame = storage_control_frame(refresh_endpoint, request, 512, &length);
        g_autoptr(JsonParser) parser = json_parser_new();
        if (frame == NULL || !json_parser_load_from_data(parser, frame, length, NULL))
            return FALSE;
        JsonNode *root = json_parser_get_root(parser);
        if (root == NULL || !JSON_NODE_HOLDS_OBJECT(root))
            return FALSE;
        JsonObject *result = json_node_get_object(root);
        const char *status = response_string(result, "status");
        if (id == NULL && g_strcmp0(status, "busy") == 0) {
            /* An ordinary listing is already in flight. */
        } else {
            const char *received_id = response_string(result, "id");
            if (!valid_id(received_id) || (id != NULL && strcmp(id, received_id) != 0))
                return FALSE;
            if (g_strcmp0(status, "ok") == 0 || g_strcmp0(status, "partial") == 0)
                return storage_mount_generation(refresh_mount, directory, refresh->identity, current)
                       && strcmp(generation, current) == 0;
            if (g_strcmp0(status, "queued") != 0)
                return FALSE;
            if (id == NULL)
                id = g_strdup(received_id);
        }
        g_usleep(250 * 1000);
    } while (g_get_monotonic_time() < deadline);
    return FALSE;
}

static void refresh_worker(GTask *task, gpointer source, gpointer data, GCancellable *cancellable)
{
    (void)source;
    (void)cancellable;
    g_task_return_boolean(task, request_refresh(data));
}

static void refresh_finished(GObject *source, GAsyncResult *result, gpointer unused)
{
    (void)source;
    (void)unused;
    Refresh *refresh = g_task_get_task_data(G_TASK(result));
    gboolean success = g_task_propagate_boolean(G_TASK(result), NULL);
    active_refreshes--;
    g_autoptr(GObject) window = g_weak_ref_get(&refresh->window);
    if (window == NULL)
        return;
    WindowRefresh *state = g_object_get_data(window, state_key);
    g_autoptr(GObject) slot = g_weak_ref_get(&state->slot);
    if (state->view != refresh->view || slot == NULL || state->action == NULL)
        return;
    state->pending = FALSE;
    if (!success) {
        g_warning("Storage server refresh did not publish a directory listing");
        return;
    }
    const char *directory = refresh->relative[1] ? refresh->relative + 1 : ".";
    if (!storage_cached_directory_matches(refresh_mount, directory, refresh->identity))
        return;
    state->replaying = TRUE;
    g_action_activate(G_ACTION(state->action), NULL);
    state->replaying = FALSE;
}

static void reload_activated(GSimpleAction *action, GVariant *parameter, GObject *window)
{
    (void)action;
    (void)parameter;
    WindowRefresh *state = g_object_get_data(window, state_key);
    if (state->replaying || state->pending || state->directory == NULL)
        return;
    g_autofree char *path = g_file_get_path(state->directory);
    gsize base = strlen(refresh_mount);
    if (path == NULL || !g_str_has_prefix(path, refresh_mount) ||
        (path[base] != '/' && path[base] != '\0'))
        return;
    const char *relative = path[base] == '\0' ? "/" : path + base;
    if (strlen(relative) > MAX_PATH_BYTES)
        return;

    gint64 now = g_get_monotonic_time();
    gint64 first = state->first;
    state->first = state->second;
    state->second = now;
    if (first == 0 || now - first > GESTURE_WINDOW)
        return;
    state->first = state->second = 0;
    if (active_refreshes >= MAX_CLIENT_REFRESHES) {
        g_warning("Storage server refresh is busy");
        return;
    }
    StorageDirectoryIdentity identity = storage_cached_directory(
        refresh_mount, relative[1] ? relative + 1 : ".");
    if (identity.inode == 0) {
        g_warning("Storage server refresh could not identify the current mounted directory");
        return;
    }
    state->pending = TRUE;
    active_refreshes++;
    Refresh *refresh = g_new0(Refresh, 1);
    g_weak_ref_init(&refresh->window, window);
    refresh->view = state->view;
    refresh->identity = identity;
    refresh->relative = g_strdup(relative);
    refresh->gesture_at = now;
    g_autoptr(GTask) task = g_task_new(NULL, NULL, refresh_finished, NULL);
    g_task_set_task_data(task, refresh, refresh_free);
    g_task_run_in_thread(task, refresh_worker);
}

static void observe_window(GApplication *app, GObject *window, gpointer unused)
{
    (void)app;
    (void)unused;
    if (!G_IS_ACTION_MAP(window) || !G_IS_ACTION_GROUP(window) ||
        !readable_property(window, "active-slot", G_TYPE_OBJECT) ||
        g_object_get_data(window, state_key) != NULL)
        return;
    WindowRefresh *state = g_new0(WindowRefresh, 1);
    g_weak_ref_init(&state->slot, NULL);
    g_object_set_data_full(window, state_key, state, window_refresh_free);
    g_signal_connect(window, "notify::active-slot", G_CALLBACK(slot_changed), NULL);
    slot_changed(window, NULL, NULL);
}

static gboolean observe_application(gpointer unused)
{
    (void)unused;
    GApplication *app = g_application_get_default();
    if (app == NULL || g_signal_lookup("window-added", G_OBJECT_TYPE(app)) == 0 ||
        !readable_property(G_OBJECT(app), "active-window", G_TYPE_OBJECT))
        return G_SOURCE_REMOVE;
    g_signal_connect_after(app, "window-added", G_CALLBACK(observe_window), NULL);
    g_autoptr(GObject) current = NULL;
    g_object_get(app, "active-window", &current, NULL);
    if (current != NULL)
        observe_window(app, current, NULL);
    return G_SOURCE_REMOVE;
}

void storage_observe_reload(const char *mount, const char *endpoint)
{
    if (mount == NULL || mount[0] != '/' || strlen(mount) < 2 ||
        strlen(mount) > MAX_PATH_BYTES || endpoint == NULL ||
        endpoint[0] != '/' || strlen(endpoint) > 107)
        return;
    refresh_mount = mount;
    refresh_endpoint = endpoint;
    g_idle_add(observe_application, NULL);
}
