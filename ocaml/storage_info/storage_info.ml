type outcome = { status : int; stdout : string; stderr : string }

type decoder_failure = No_decoder | Decoder_failed of string

type world = {
  exists : string -> bool;
  readable : string -> bool;
  decode : string list -> (string, decoder_failure) result;
}

let exit_invalid_config = 1
let exit_usage = 2
let exit_unimplemented = 70
let exit_decoder = 71
let exit_output = 74

let slice = "storage info (OCaml slice): "

(* Keep slice diagnostics on one line even for paths with control bytes.
   The Click-compatible output and usage paths are separate. *)
let failure status text =
  let control c = Char.code c < 32 || Char.code c = 127 in
  let text = if String.exists control text then String.escaped text else text in
  { status; stdout = ""; stderr = slice ^ text ^ "\n" }

let unimplemented what = failure exit_unimplemented ("unimplemented: " ^ what)

let decoder_failed what = failure exit_decoder ("decoder adapter: " ^ what)

let output_failed = failure exit_output "could not write the output"

let invalid_config path raised =
  failure exit_invalid_config
    ("invalid user.storage.config on " ^ path ^ ": the Python decoder raises "
   ^ raised)

let usage = "Usage: storage info [OPTIONS] PATH\n"

(* click's UsageError.show for an error that carries this command's
   context: the usage line and the hint, then the error. *)
let usage_error message =
  {
    status = exit_usage;
    stdout = "";
    stderr =
      usage ^ "Try 'storage info --help' for help.\n\nError: " ^ message
      ^ "\n";
  }

(* The same for the one usage error click raises without the context, a
   value given to --help: the error alone. *)
let usage_error_without_context message =
  { status = exit_usage; stdout = ""; stderr = "Error: " ^ message ^ "\n" }

(* click's help page for this command. click wraps it, and the usage line
   above, to the terminal width less two, but never to less than 50 columns,
   and no line here is longer than that. *)
let help =
  {
    status = 0;
    stdout =
      usage
      ^ "\n\
        \  Show storage information for a file or directory\n\n\
         Options:\n\
        \  --help  Show this message and exit.\n";
    stderr = "";
  }

(* click.Path(exists=True): the path must stat, then be readable. *)
let path_problem world path =
  let invalid problem =
    match Py_value.repr_str path with
    | Ok quoted ->
        usage_error
          ("Invalid value for 'PATH': Path " ^ quoted ^ " " ^ problem)
    | Error what -> unimplemented what
  in
  if not (world.exists path) then Some (invalid "does not exist.")
  else if not (world.readable path) then Some (invalid "is not readable.")
  else None

let render path config =
  let {
    File_config.replica_count;
    preferred_backends;
    encrypted;
    encryption_backends;
    recomputable;
    recompute_cmd;
    custom;
  } =
    config
  in
  let buffer = Buffer.create 256 in
  let line text =
    Buffer.add_string buffer text;
    Buffer.add_char buffer '\n'
  in
  line ("Storage configuration for " ^ path ^ ":");
  line ("  Replica count: " ^ string_of_int replica_count);
  if preferred_backends <> [] then
    line ("  Preferred backends: " ^ String.concat ", " preferred_backends);
  if encrypted then begin
    line "  Encrypted: yes";
    if encryption_backends <> [] then
      line ("  Encryption backends: " ^ String.concat ", " encryption_backends)
  end;
  if recomputable then begin
    line "  Recomputable: yes";
    match recompute_cmd with
    | Some command when command <> "" -> line ("  Recompute command: " ^ command)
    | Some _ | None -> ()
  end;
  let custom =
    match custom with
    | [] -> Ok ()
    | entries -> (
        let as_dict =
          Py_value.Dict
            (List.map (fun (key, value) -> (Py_value.Str key, value)) entries)
        in
        match Py_value.repr as_dict with
        | Ok text -> Ok (line ("  Custom config: " ^ text))
        | Error what -> Error what)
  in
  match custom with
  | Ok () -> { status = 0; stdout = Buffer.contents buffer; stderr = "" }
  | Error what -> unimplemented what

let records world lookups =
  if lookups = [] then Ok []
  else
    match world.decode lookups with
    | Error No_decoder ->
        Error
          (unimplemented
             "reading user.storage.config without a decoder adapter (set \
              STORAGE_INFO_XATTR_DECODER)")
    | Error (Decoder_failed what) -> Error (decoder_failed what)
    | Ok stream -> (
        match Decoder_wire.parse stream with
        | Error what -> Error (decoder_failed what)
        | Ok parsed ->
            let actual = List.length parsed and expected = List.length lookups in
            (* An exception ends the Python inheritance walk. A short
               response without that terminal record is a protocol error. *)
            let stopped =
              match List.rev parsed with
              | Decoder_wire.Raised _ :: _ -> actual < expected
              | _ -> false
            in
            if actual = expected || stopped then Ok parsed
            else
              Error
                (decoder_failed
                   (Printf.sprintf "%d records for %d paths"
                      (List.length parsed) (List.length lookups))))

(* The Python reads and decodes nearest first, before it merges anything, so
   the nearest path whose decoding raises is the one it dies on. *)
let rec first_raise lookups parsed =
  match (lookups, parsed) with
  | path :: _, Decoder_wire.Raised raised :: _ -> Some (path, raised)
  | _ :: paths, _ :: rest -> first_raise paths rest
  | _, [] | [], _ -> None

let rec configs_of collected = function
  | [] -> Ok (List.rev collected)
  | value :: rest -> (
      match File_config.of_value value with
      | Ok config -> configs_of (config :: collected) rest
      | Error (File_config.Unimplemented what) -> Error (unimplemented what)
      | Error (File_config.Malformed what) -> Error (decoder_failed what))

let show world path =
  let lookups = Lexical_path.lookups path in
  match records world lookups with
  | Error outcome -> outcome
  | Ok parsed -> (
      match first_raise lookups parsed with
      | Some (at, raised) -> invalid_config at raised
      | None -> (
          let nearest_first =
            List.filter_map
              (function Decoder_wire.Config value -> Some value | _ -> None)
              parsed
          in
          match configs_of [] (List.rev nearest_first) with
          | Error outcome -> outcome
          | Ok outermost_first ->
              render path (File_config.inherit_configs outermost_first)))

(* click.echo removes these from text it writes to anything but a terminal:
   ESC, '[', any run of ";?0-9", then one ASCII letter. *)
let has_ansi_sequence text =
  let length = String.length text in
  let rec after_parameters index =
    if index < length then
      match text.[index] with
      | ';' | '?' | '0' .. '9' -> after_parameters (index + 1)
      | _ -> index
    else index
  in
  let is_letter = function 'a' .. 'z' | 'A' .. 'Z' -> true | _ -> false in
  let rec from index =
    match String.index_from_opt text index '\x1b' with
    | None -> false
    | Some escape ->
        let sequence =
          escape + 1 < length
          && text.[escape + 1] = '['
          &&
          let stop = after_parameters (escape + 2) in
          stop < length && is_letter text.[stop]
        in
        sequence || from (escape + 1)
  in
  from 0

let command world arguments =
  if not (List.for_all String.is_valid_utf_8 arguments) then
    unimplemented "an argument that is not UTF-8"
  else
    match Command_line.parse arguments with
    | Error (Command_line.No_such_option { name; close_to_help }) ->
        usage_error
          ("No such option: " ^ name
          ^ if close_to_help then " Did you mean --help?" else "")
    | Error Command_line.Help_given_a_value ->
        usage_error_without_context "Option '--help' does not take a value."
    | Ok Command_line.Help -> help
    | Ok (Command_line.Positional []) -> usage_error "Missing argument 'PATH'."
    | Ok (Command_line.Positional (path :: extra)) -> (
        (* click converts PATH before it rejects extra arguments. *)
        match path_problem world path with
        | Some outcome -> outcome
        | None -> (
            match extra with
            | [] -> show world path
            | [ one ] ->
                usage_error ("Got unexpected extra argument (" ^ one ^ ")")
            | several ->
                usage_error
                  ("Got unexpected extra arguments ("
                 ^ String.concat " " several ^ ")")))

(* What the Python CLI would print here depends on whether it is writing to
   a terminal. The slice's own messages are not click's and are left alone. *)
let run world arguments =
  let outcome = command world arguments in
  if
    (outcome.status = 0 || outcome.status = exit_usage)
    && (has_ansi_sequence outcome.stdout || has_ansi_sequence outcome.stderr)
  then
    unimplemented
      "an ANSI escape sequence in the output (click removes it unless \
       writing to a terminal)"
  else outcome
