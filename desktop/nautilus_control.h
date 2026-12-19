#ifndef STORAGE_NAUTILUS_CONTROL_H
#define STORAGE_NAUTILUS_CONTROL_H

#include <gio/gio.h>

#define MAX_PATH_BYTES 768
#define GENERATION_BYTES 32

G_GNUC_INTERNAL char *storage_hex_encode(const char *raw);
G_GNUC_INTERNAL char *storage_control_frame(const char *endpoint, const char *request,
                                          gsize limit, gsize *length);
G_GNUC_INTERNAL guint64 storage_cached_mount_id(const char *mount, const char *relative);
G_GNUC_INTERNAL gboolean storage_mount_generation(const char *mount, const char *relative,
                                                  guint64 mount_id,
                                                  char generation[GENERATION_BYTES + 1]);
G_GNUC_INTERNAL void storage_observe_reload(const char *mount, const char *endpoint);

#endif
