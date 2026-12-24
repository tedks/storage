(** Values a Python YAML decoder produces, as the decoder adapter reports them.

    Only what [storage info] prints is modelled. [Other] carries the Python
    type name of anything else, so that an unmodelled value is refused by
    name and never rendered approximately. *)

type t =
  | None_
  | Bool of bool
  | Int of string  (** canonical decimal digits, of any magnitude *)
  | Str of string  (** UTF-8 *)
  | List of t list
  | Dict of (t * t) list  (** in insertion order *)
  | Other of string  (** a Python type this module does not model *)

val type_name : t -> string
(** The Python type name: [NoneType], [bool], [int], [str], [list], [dict],
    or the name [Other] carries. *)

val repr_str : string -> (string, string) result
(** Python's [repr] of a [str], for ASCII strings. Whether a non-ASCII
    character is escaped depends on Unicode tables this module does not
    carry, so such a string is [Error]. *)

val repr : t -> (string, string) result
(** Python's [repr] of a value, or [Error what] naming the first part of it
    that is not rendered here. *)
