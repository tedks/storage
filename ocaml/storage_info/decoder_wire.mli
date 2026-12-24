(** What the xattr/YAML decoder adapter writes: one record per visited path, through the first exception.

    The slice does not read extended attributes or parse YAML. It asks the
    adapter, which runs the Python implementation's own decoder, and parses
    the answer here. The format is in [ocaml/differential/xattr_yaml_decoder.py]. *)

type record =
  | Absent  (** [get_file_config] returned [None]: no config, or none readable *)
  | Config of Py_value.t  (** the decoded [FileConfig], a [Dict] of its fields *)
  | Raised of string  (** [get_file_config] raised an exception of this class *)

val parse : string -> (record list, string) result
(** [parse stream] is the records of a whole version-1 stream, in order.
    [Error] describes the first place the stream departs from the format;
    nothing is skipped or repaired. Beyond the grammar, a stream is refused
    for text that is not UTF-8 and for a dict no Python dict could be: a
    list or dict as a key, or one key twice ([True] and [1] are one key).
    Keys of unmodelled types may repeat, since their names are all that is
    sent. *)
