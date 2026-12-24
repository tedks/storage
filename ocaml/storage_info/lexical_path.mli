(** Which paths [get_inherited_config] reads a config from.

    The Python walks [pathlib] parents of the path as it was typed. The walk
    is lexical: symbolic links and [..] are not resolved, and it ends before
    ["."] for a relative path and before the root for an absolute one, so
    neither is ever consulted. *)

val lookups : string -> string list
(** [lookups path] is the paths consulted for [path], nearest first, each
    spelled the way [pathlib.PurePosixPath] spells it: no empty or ["."]
    component, no trailing slash, and a root of ["//"] only for exactly two
    leading slashes. *)
