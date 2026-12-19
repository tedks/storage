#ifndef STORAGE_NAUTILUS_CONTROL_H
#define STORAGE_NAUTILUS_CONTROL_H

#include <gio/gio.h>

#define MAX_PATH_BYTES 768
#define GENERATION_BYTES 32

typedef struct {
    guint64 mount_id;
    guint64 inode;
} StorageDirectoryIdentity;

G_GNUC_INTERNAL char *storage_hex_encode(const char *raw);
G_GNUC_INTERNAL char *storage_control_frame(const char *endpoint, const char *request,
                                          gsize limit, gsize *length);
G_GNUC_INTERNAL StorageDirectoryIdentity storage_cached_directory(const char *mount,
                                                                  const char *relative);
G_GNUC_INTERNAL gboolean storage_cached_directory_matches(const char *mount,
                                                           const char *relative,
                                                           StorageDirectoryIdentity expected);
G_GNUC_INTERNAL gboolean storage_mount_generation(const char *mount, const char *relative,
                                                  StorageDirectoryIdentity expected,
                                                  char generation[GENERATION_BYTES + 1]);
G_GNUC_INTERNAL void storage_observe_reload(const char *mount, const char *endpoint);

#endif
