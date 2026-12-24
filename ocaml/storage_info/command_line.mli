(** The arguments of [storage info] as click's option parser sorts them.

    The command has one option, [--help], and takes its other arguments by
    position. click looks for options through the whole list, on both sides
    of the path:

    - an argument that begins with [-] and is longer than that is an option;
    - a bare [--] ends the search: it is dropped, and every argument after
      it is positional, another [--] included;
    - anything else is positional, [-] alone and the empty string too.

    Arguments are read as UTF-8, a character being what Python's [str]
    holds: one Unicode scalar value. For an argument that is not UTF-8 the
    answer is defined and means nothing; [Storage_info] refuses those
    before it asks. *)

type t =
  | Help
      (** [--help] was given. It is acted on before any positional argument
          is looked at, so those are not kept. *)
  | Positional of string list  (** the positional arguments, in order *)

type problem =
  | No_such_option of { name : string; close_to_help : bool }
      (** [name] is the option as click names it: all of [--name] up to a
          [=], but only the first character of [-name]. [close_to_help] is
          whether click adds "Did you mean --help?", which it does for a
          [--name] that Python's [difflib] finds similar to [--help]. *)
  | Help_given_a_value  (** [--help=], with anything or nothing after it *)

val parse : string list -> (t, problem) result
(** [parse arguments] is how click sorts [arguments], or the problem with
    the first option in the list that has one. A problem anywhere before a
    bare [--] comes before [Help], wherever [--help] stands. *)
