# Opt-in host ABI build. The shared object loads into the installed Nautilus,
# so use the matching native GIO/JSON-GLib development packages.
genrule(
    name = "nautilus_bridge",
    srcs = ["nautilus_additions.c", "nautilus_refresh.c", "nautilus_control.h"],
    outs = ["libstorage-nautilus.so"],
    cmd = "PATH=/usr/bin:/bin " +
          "\"$${STORAGE_NAUTILUS_CC:-/usr/bin/cc}\" -shared -fPIC -Wall -Wextra -Werror -O2 -o $@ " +
          "$(location nautilus_additions.c) $(location nautilus_refresh.c) " +
          "$$(pkg-config --cflags --libs gio-2.0 json-glib-1.0) -ldl",
    local = True,
    tags = ["manual"],
)

# Synthetic worker coverage using native headers and an in-process socket.
genrule(
    name = "mount_identity_probe",
    srcs = ["mount_identity_test.c", "nautilus_additions.c", "nautilus_control.h", "nautilus_refresh.c"],
    outs = ["mount-identity-probe"],
    cmd = "PATH=/usr/bin:/bin " +
          "\"$${STORAGE_NAUTILUS_CC:-/usr/bin/cc}\" -Wall -Wextra -Werror -O2 -o $@ " +
          "$(location mount_identity_test.c) $(location nautilus_refresh.c) " +
          "-Wl,--wrap=syscall,--wrap=stat,--wrap=statx,--wrap=fstatfs,--wrap=getxattr " +
          "-Wl,--wrap=g_file_get_contents " +
          "$$(pkg-config --cflags --libs gio-2.0 json-glib-1.0) -ldl",
    executable = True,
    local = True,
    tags = ["manual"],
)
