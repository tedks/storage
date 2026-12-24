(** [storage info ARGUMENTS] as the Python CLI behaves, over an abstract
    world.

    Everything here is a pure function of the arguments and of [world]: what
    exists, what is readable, and what the decoder adapter answers. The
    executable supplies the real ones; tests supply fakes. [--help] and an
    error in the options ask [world] nothing.

    Exit statuses: [0], and [2] for a usage error, are the Python CLI's own,
    with the same bytes on stdout and stderr. The others are this slice's:

    - [exit_invalid_config]: the Python decoder raises for a config on the
      lookup path, where the Python CLI dies with that traceback and the
      same status. One line names the path and the exception class.
    - [exit_unimplemented]: the input is outside what this slice
      implements. It never guesses; one line names what it refused.
    - [exit_decoder]: the decoder adapter failed or broke the wire format.
    - [exit_output]: stdout or stderr could not be written. *)

type outcome = { status : int; stdout : string; stderr : string }

type decoder_failure =
  | No_decoder  (** no adapter is configured *)
  | Decoder_failed of string

type world = {
  exists : string -> bool;  (** [os.stat(path)] succeeds *)
  readable : string -> bool;  (** [os.access(path, os.R_OK)] *)
  decode : string list -> (string, decoder_failure) result;
      (** the adapter's whole output for these paths, in this order *)
}

val exit_invalid_config : int
val exit_usage : int
val exit_unimplemented : int
val exit_decoder : int
val exit_output : int

val output_failed : outcome
(** What the executable reports, as far as it still can, when writing an
    outcome fails. *)

val run : world -> string list -> outcome
(** [run world arguments] is what [storage info ARGUMENTS] prints and
    returns. [world.decode] is called at most once, and not at all when no
    path is consulted.

    The Python's output is not a function of the world alone: click removes
    ANSI escape sequences from what it writes unless the stream is a
    terminal. An outcome that would contain one is refused instead. *)
