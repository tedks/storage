(* Linux metadata for the mount only. Keep seconds and nanoseconds separate:
   float timestamps round, and one signed nanosecond counter would overflow
   for some valid filesystem dates. Layout shared with native_metadata.c. *)
type t = {
  mode : int;
  uid : int;
  gid : int;
  size : int64;
  blocks : int64;
  links : int;
  atime : int64;
  atime_ns : int;
  mtime : int64;
  mtime_ns : int;
  ctime : int64;
  ctime_ns : int;
}

external lstat : string -> t = "storage_mount_lstat"
external fstat : Unix.file_descr -> t = "storage_mount_fstat"
