(** [storage.file_config.FileConfig] and its inheritance along a path. *)

type t = {
  replica_count : int;  (** [-1] means every member *)
  preferred_backends : string list;
  encrypted : bool;
  encryption_backends : string list;
  recomputable : bool;
  recompute_cmd : string option;
  custom : (string * Py_value.t) list;  (** in insertion order *)
}

val default : t
(** [FileConfig()]: one replica, nothing else set. *)

type refusal =
  | Malformed of string
      (** not the seven fields the decoder adapter promises *)
  | Unimplemented of string
      (** a decodable config with a field shape this slice does not handle *)

val of_value : Py_value.t -> (t, refusal) result
(** The config a [Decoder_wire.Config] record carries. Every field is
    checked, whether or not [storage info] would go on to print it: an
    integer [replica_count] within the native range, lists of strings,
    booleans, an optional string, and a [custom] dict with string keys. *)

val inherit_configs : t list -> t
(** [inherit_configs configs] is [get_inherited_config]'s fold over the
    configs found on the lookup path, outermost first. The replica count is
    [Replica_count.inherit_counts] of theirs. *)
