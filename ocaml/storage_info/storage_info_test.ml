(* Unit tests for the pure modules behind the OCaml [storage info] slice.

   Nothing here touches the filesystem or runs a process: the world is a
   fake, and the decoder adapter's answers are written out in its wire
   format. Where an expected text is the Python CLI's (a usage error, a
   rendered config), it is as ocaml/differential/golden.json records it for
   the same shape of input; the slice's own messages are stated here. *)

let checks = ref 0
let failures = ref 0

let fail name expected actual =
  incr failures;
  prerr_endline
    (Printf.sprintf "FAIL %s\n  expected %s\n  actual   %s" name expected actual)

let check_int name expected actual =
  incr checks;
  if expected <> actual then
    fail name (string_of_int expected) (string_of_int actual)

let check_string name expected actual =
  incr checks;
  if expected <> actual then
    fail name (Printf.sprintf "%S" expected) (Printf.sprintf "%S" actual)

let check_strings name expected actual =
  let show items =
    "[" ^ String.concat "; " (List.map (Printf.sprintf "%S") items) ^ "]"
  in
  incr checks;
  if expected <> actual then fail name (show expected) (show actual)

let show_result = function Ok text -> "Ok " ^ text | Error what -> "Error " ^ what

let check_result name expected actual =
  check_string name (show_result expected) (show_result actual)

(* Replica_count: the inherited count. *)

let () =
  let count name expected counts =
    check_int ("inherit_counts " ^ name) expected
      (Replica_count.inherit_counts counts)
  in
  count "nothing configured" 1 [];
  count "one config" 3 [ 3 ];
  count "zero keeps the default" 1 [ 0 ];
  count "a negative other than -1 keeps the default" 1 [ -5 ];
  count "ancestor above leaf" 4 [ 4; 2; 3 ];
  count "maximum in the middle" 5 [ 2; 5; 3 ];
  count "-1 in the middle sticks" (-1) [ 2; -1; 3 ];
  count "-1 on the leaf" (-1) [ 3; -1 ];
  count "-1 on the outermost ancestor" (-1) [ -1; 2 ]

(* Lexical_path: which paths are consulted. *)

let () =
  let lookups path expected =
    check_strings ("lookups " ^ path) expected (Lexical_path.lookups path)
  in
  lookups "t/a/b/f" [ "t/a/b/f"; "t/a/b"; "t/a"; "t" ];
  lookups "." [];
  lookups "" [];
  lookups "./" [];
  lookups ".." [ ".." ];
  lookups "../x" [ "../x"; ".." ];
  lookups "a/.." [ "a/.."; "a" ];
  lookups "./t//a/./b/" [ "t/a/b"; "t/a"; "t" ];
  lookups "/" [];
  lookups "/a/b" [ "/a/b"; "/a" ];
  lookups "//a/b" [ "//a/b"; "//a" ];
  lookups "///a" [ "/a" ];
  lookups "//" []

(* Command_line: which arguments are options, and what is wrong with them. *)

let () =
  let show = function
    | Ok Command_line.Help -> "help"
    | Ok (Command_line.Positional arguments) ->
        "positional ["
        ^ String.concat "; " (List.map (Printf.sprintf "%S") arguments)
        ^ "]"
    | Error (Command_line.No_such_option { name; close_to_help }) ->
        Printf.sprintf "no such option %S%s" name
          (if close_to_help then ", close to --help" else "")
    | Error Command_line.Help_given_a_value -> "--help given a value"
  in
  let parses arguments expected =
    check_string
      ("parse [" ^ String.concat "; " arguments ^ "]")
      expected
      (show (Command_line.parse arguments))
  in
  parses [] "positional []";
  parses [ "a"; "b" ] {|positional ["a"; "b"]|};
  parses [ "-" ] {|positional ["-"]|};
  parses [ "" ] {|positional [""]|};
  parses [ "a"; "--" ] {|positional ["a"]|};
  parses [ "a"; "--"; "b" ] {|positional ["a"; "b"]|};
  parses [ "--"; "-x"; "--help"; "--" ] {|positional ["-x"; "--help"; "--"]|};
  parses [ "--help" ] "help";
  parses [ "a"; "--help"; "b" ] "help";
  parses [ "--help"; "--help" ] "help";
  parses [ "--help"; "--"; "-x" ] "help";
  parses [ "--help=1" ] "--help given a value";
  parses [ "--help=" ] "--help given a value";
  parses [ "--help"; "--help=1" ] "--help given a value";
  parses [ "--help=1"; "--bogus" ] "--help given a value";
  parses [ "-x" ] {|no such option "-x"|};
  parses [ "a"; "-x" ] {|no such option "-x"|};
  parses [ "-xyz" ] {|no such option "-x"|};
  parses [ "-x=1" ] {|no such option "-x"|};
  parses [ "-=" ] {|no such option "-="|};
  parses [ "-\xc3\xa9a" ] {|no such option "-\195\169"|};
  parses [ "--bogus" ] {|no such option "--bogus"|};
  parses [ "--bogus=1" ] {|no such option "--bogus"|};
  parses [ "--=x" ] {|no such option "--"|};
  parses [ "---" ] {|no such option "---"|};
  parses [ "--help"; "--bogus" ] {|no such option "--bogus"|};
  parses [ "--bogus"; "--help" ] {|no such option "--bogus"|};
  parses [ "-a"; "--bogus"; "-c" ] {|no such option "-a"|};
  parses [ "--bogus=1"; "--help=1" ] {|no such option "--bogus"|};
  parses [ "-x"; "--"; "a" ] {|no such option "-x"|};
  (* difflib's ratio against --help, at least 0.6: twice the matched
     characters over the characters of both. *)
  parses [ "--hel" ] {|no such option "--hel", close to --help|};
  parses [ "--hel=1" ] {|no such option "--hel", close to --help|};
  parses [ "--help-me" ] {|no such option "--help-me", close to --help|};
  parses [ "--hlep" ] {|no such option "--hlep", close to --help|};
  (* The longest block need not come first: here it is "help", and the "--"
     to its left counts as well. *)
  parses [ "--xxhelp" ] {|no such option "--xxhelp", close to --help|};
  (* Of several longest blocks difflib keeps the first it finds and looks
     only on either side of it. After "--" that is the "h", which leaves
     nothing: the "e" and the "p" stand before it in the name and after it
     in --help. 3 of 11 characters match, where "e" and "p" would make 4. *)
  parses [ "--eph" ] {|no such option "--eph"|};
  parses [ "--hx" ] {|no such option "--hx", close to --help|};
  parses [ "--hxx" ] {|no such option "--hxx"|};
  parses [ "--helpxxxxxxxx" ] {|no such option "--helpxxxxxxxx", close to --help|};
  parses [ "--helpxxxxxxxxx" ] {|no such option "--helpxxxxxxxxx"|};
  parses [ "--HELP" ] {|no such option "--HELP"|};
  parses [ "-help" ] {|no such option "-h"|};
  (* Four characters, three of them matched: 6 / 10. In bytes it would be
     6 / 11. *)
  parses [ "--h\xc3\xa9" ] {|no such option "--h\195\169", close to --help|};
  parses [ "--" ^ String.make 298 'h' ]
    (Printf.sprintf "no such option %S" ("--" ^ String.make 298 'h'))

(* Py_value: Python's repr. *)

let () =
  let quoted name text expected =
    check_result ("repr_str " ^ name) expected (Py_value.repr_str text)
  in
  quoted "plain" "plain" (Ok "'plain'");
  quoted "empty" "" (Ok "''");
  quoted "single quote" "it's" (Ok "\"it's\"");
  quoted "double quote" "say \"q\"" (Ok "'say \"q\"'");
  quoted "both quotes" "it's \"q\"" (Ok "'it\\'s \"q\"'");
  quoted "controls" "a\tb\nc\rd\\e\x01\x7f" (Ok "'a\\tb\\nc\\rd\\\\e\\x01\\x7f'");
  quoted "non-ASCII" "n\xc3\xb6pe" (Error "repr of a non-ASCII str");
  let open Py_value in
  check_result "repr nested"
    (Ok "{'b': 1, 'a': 'z', 'c': [1, 'two'], 'd': {'e': None, 'f': True}}")
    (repr
       (Dict
          [
            (Str "b", Int "1");
            (Str "a", Str "z");
            (Str "c", List [ Int "1"; Str "two" ]);
            (Str "d", Dict [ (Str "e", None_); (Str "f", Bool true) ]);
          ]));
  check_result "repr empties and scalars"
    (Ok "[[], {}, '', False, -3, 123456789012345678901234567890]")
    (repr
       (List
          [
            List [];
            Dict [];
            Str "";
            Bool false;
            Int "-3";
            Int "123456789012345678901234567890";
          ]));
  check_result "repr keys of other types" (Ok "{1: 'b', None: 'c'}")
    (repr (Dict [ (Int "1", Str "b"); (None_, Str "c") ]));
  check_result "repr refuses an unmodelled value" (Error "repr of float")
    (repr (Dict [ (Str "ratio", Other "float") ]));
  check_result "repr refuses an unmodelled key"
    (Error "repr of datetime.date")
    (repr (Dict [ (Other "datetime.date", Int "1") ]))

(* The decoder adapter's wire format, written the way the adapter writes it. *)

let header = "storage-info-wire 1\n"

let counted tag text = Printf.sprintf "%c%d:%s" tag (String.length text) text

let rec encode value =
  let open Py_value in
  match value with
  | None_ -> "n"
  | Bool true -> "t"
  | Bool false -> "f"
  | Int digits -> "i" ^ digits ^ ";"
  | Str text -> counted 's' text
  | List items ->
      Printf.sprintf "l%d:%s" (List.length items)
        (String.concat "" (List.map encode items))
  | Dict pairs ->
      Printf.sprintf "d%d:%s" (List.length pairs)
        (String.concat ""
           (List.map (fun (key, item) -> encode key ^ encode item) pairs))
  | Other name -> counted 'o' name

let strings items = Py_value.List (List.map (fun item -> Py_value.Str item) items)

let config ?(count = Py_value.Int "1") ?(preferred = strings [])
    ?(encrypted = Py_value.Bool false) ?(encryption = strings [])
    ?(recomputable = Py_value.Bool false) ?(command = Py_value.None_)
    ?(custom = Py_value.Dict []) () =
  let open Py_value in
  Dict
    [
      (Str "replica_count", count);
      (Str "preferred_backends", preferred);
      (Str "encrypted", encrypted);
      (Str "encryption_backends", encryption);
      (Str "recomputable", recomputable);
      (Str "recompute_cmd", command);
      (Str "custom", custom);
    ]

let replicas count = config ~count:(Py_value.Int (string_of_int count)) ()

let record_line = function
  | Decoder_wire.Absent -> "A\n"
  | Decoder_wire.Config value -> "C" ^ encode value ^ "\n"
  | Decoder_wire.Raised name -> "E" ^ counted 's' name ^ "\n"

let stream records = header ^ String.concat "" (List.map record_line records)

let () =
  let parses name text expected =
    let shown =
      match Decoder_wire.parse text with
      | Ok records -> Ok (String.concat "" (List.map record_line records))
      | Error what -> Error what
    in
    check_result ("wire " ^ name) expected shown
  in
  parses "no records" header (Ok "");
  parses "absent" (header ^ "A\n") (Ok "A\n");
  parses "raised" (header ^ "Es9:TypeError\n") (Ok "Es9:TypeError\n");
  let full =
    record_line
      (Decoder_wire.Config
         (config ~count:(Py_value.Int "-1")
            ~preferred:(strings [ "m0"; "m\xc3\xa9" ])
            ~command:(Py_value.Str "one\ntwo")
            ~encrypted:(Py_value.Bool true)
            ~custom:
              (Py_value.Dict
                 [ (Py_value.Str "k", Py_value.Other "float") ])
            ()))
  in
  parses "every value kind round-trips" (header ^ "A\n" ^ full) (Ok ("A\n" ^ full));
  parses "missing header" "A\n"
    (Error "the stream does not start with the version 1 header");
  parses "unknown record tag" (header ^ "X\n") (Error "unknown record tag at byte 20");
  parses "unknown value tag" (header ^ "Cd1:s1:kz\n")
    (Error "unknown value tag at byte 28");
  parses "record without its newline" (header ^ "A") (Error "expected '\\n' at byte 21");
  parses "truncated string" (header ^ "Es9:Type")
    (Error "length runs past the end of the stream at byte 24");
  parses "config that is not a dict" (header ^ "Cn\n")
    (Error "a config record that is not a dict at byte 22");
  parses "leading zero" (header ^ "Es09:TypeError\n")
    (Error "number with a leading zero at byte 22");
  parses "negative zero" (header ^ "Cd1:s1:ki-0;\n")
    (Error "negative zero at byte 31");
  parses "string that is not UTF-8" (header ^ "Cd1:s1:ks1:\xff\n")
    (Error "str that is not UTF-8 at byte 32");
  parses "type name that is not UTF-8" (header ^ "Cd1:s1:ko1:\xff\n")
    (Error "type name that is not UTF-8 at byte 32");
  parses "exception name that is not UTF-8" (header ^ "Es1:\xff\n")
    (Error "exception name that is not UTF-8 at byte 25");
  parses "one key twice" (header ^ "Cd2:s1:kns1:kn\n")
    (Error "repeated dict key at byte 33");
  parses "True and 1 are one key" (header ^ "Cd2:tni1;n\n")
    (Error "repeated dict key at byte 29");
  parses "a list as a key" (header ^ "Cd1:l0:n\n")
    (Error "dict key that Python cannot hash at byte 27");
  parses "unmodelled keys may share a name" (header ^ "Cd2:o5:floatno5:floatn\n")
    (Ok "Cd2:o5:floatno5:floatn\n")

(* File_config: field shapes and inheritance. *)

let () =
  let refusal name value expected =
    let shown =
      match File_config.of_value value with
      | Ok _ -> "accepted"
      | Error (File_config.Unimplemented what) -> "unimplemented: " ^ what
      | Error (File_config.Malformed what) -> "malformed: " ^ what
    in
    check_string ("of_value " ^ name) expected shown
  in
  let open Py_value in
  refusal "defaults" (config ()) "accepted";
  refusal "largest native count" (config ~count:(Int "4611686018427387903") ())
    "accepted";
  refusal "count beyond the native range"
    (config ~count:(Int "4611686018427387904") ())
    "unimplemented: replica_count outside the native integer range";
  refusal "count as a string" (config ~count:(Str "3") ())
    "unimplemented: replica_count of type str";
  refusal "count as a bool" (config ~count:(Bool true) ())
    "unimplemented: replica_count of type bool";
  refusal "count as None" (config ~count:None_ ())
    "unimplemented: replica_count of type NoneType";
  refusal "count as a float" (config ~count:(Other "float") ())
    "unimplemented: replica_count of type float";
  refusal "backends as a string" (config ~preferred:(Str "abc") ())
    "unimplemented: preferred_backends of type str";
  refusal "backend item as an int" (config ~preferred:(List [ Int "1" ]) ())
    "unimplemented: preferred_backends item of type int";
  refusal "encrypted as a string" (config ~encrypted:(Str "yes") ())
    "unimplemented: encrypted of type str";
  refusal "command as an int" (config ~command:(Int "5") ())
    "unimplemented: recompute_cmd of type int";
  refusal "custom as a list" (config ~custom:(List []) ())
    "unimplemented: custom of type list";
  refusal "custom key as an int" (config ~custom:(Dict [ (Int "1", Str "a") ]) ())
    "unimplemented: custom key of type int";
  refusal "not a dict" (List [])
    "malformed: a config that is not the seven FileConfig fields";
  refusal "a missing field" (Dict [ (Str "replica_count", Int "1") ])
    "malformed: a config that is not the seven FileConfig fields"

let of_value value =
  match File_config.of_value value with
  | Ok parsed -> parsed
  | Error _ -> failwith "test config was refused"

let () =
  let open Py_value in
  let inherited =
    File_config.inherit_configs
      (List.map of_value
         [
           config ~count:(Int "2")
             ~preferred:(strings [ "m0"; "m1" ])
             ~encrypted:(Bool true)
             ~encryption:(strings [ "m1" ])
             ~recomputable:(Bool true) ~command:(Str "make a")
             ~custom:(Dict [ (Str "b", Int "1"); (Str "a", Str "x") ])
             ();
           config ~count:(Int "5") ~preferred:(strings [ "m2" ])
             ~recomputable:(Bool true)
             ~custom:(Dict [ (Str "a", Str "z"); (Str "c", None_) ])
             ();
           config ~count:(Int "3") ~command:(Str "ignored") ();
         ])
  in
  check_int "inherit replica_count" 5 inherited.File_config.replica_count;
  check_strings "inherit preferred_backends: last non-empty" [ "m2" ]
    inherited.File_config.preferred_backends;
  check_string "inherit encrypted: sticks" "true"
    (string_of_bool inherited.File_config.encrypted);
  check_strings "inherit encryption_backends" [ "m1" ]
    inherited.File_config.encryption_backends;
  check_string "inherit recompute_cmd: cleared by the last recomputable" "none"
    (Option.value ~default:"none" inherited.File_config.recompute_cmd);
  check_result "inherit custom: by key, first-seen order"
    (Ok "{'b': 1, 'a': 'z', 'c': None}")
    (repr
       (Dict
          (List.map
             (fun (key, item) -> (Str key, item))
             inherited.File_config.custom)));
  check_string "inherit nothing is the default" "true"
    (string_of_bool (File_config.inherit_configs [] = File_config.default))

(* Storage_info.run over a fake world. *)

let usage message =
  "Usage: storage info [OPTIONS] PATH\nTry 'storage info --help' for help.\n\nError: "
  ^ message ^ "\n"

let help =
  "Usage: storage info [OPTIONS] PATH\n\n\
  \  Show storage information for a file or directory\n\n\
   Options:\n\
  \  --help  Show this message and exit.\n"

let slice text = "storage info (OCaml slice): " ^ text ^ "\n"

let asked = ref []

(* Every path exists and is readable unless listed. [answers] maps a lookup
   path to its record; the rest are absent. *)
let world ?(missing = []) ?(unreadable = []) answers =
  {
    Storage_info.exists = (fun path -> not (List.mem path missing));
    readable = (fun path -> not (List.mem path unreadable));
    decode =
      (fun paths ->
        asked := paths;
        let rec visit = function
          | [] -> []
          | path :: rest ->
              match List.assoc_opt path answers with
              | Some (Decoder_wire.Raised _ as error) -> [error]
              | answer -> Option.value ~default:Decoder_wire.Absent answer :: visit rest
        in
        Ok (stream (visit paths)));
  }

let decoding answer =
  {
    Storage_info.exists = (fun _ -> true);
    readable = (fun _ -> true);
    decode = (fun _ -> answer);
  }

(* A world that must not be asked anything. *)
let unasked =
  let never what _ = failwith ("the world was asked " ^ what) in
  {
    Storage_info.exists = never "whether a path exists";
    readable = never "whether a path is readable";
    decode = never "to decode";
  }

let check_outcome name ~status ~stdout ~stderr outcome =
  check_int (name ^ ": status") status outcome.Storage_info.status;
  check_string (name ^ ": stdout") stdout outcome.Storage_info.stdout;
  check_string (name ^ ": stderr") stderr outcome.Storage_info.stderr

let ok name stdout outcome = check_outcome name ~status:0 ~stdout ~stderr:"" outcome

let failed name status stderr outcome =
  check_outcome name ~status ~stdout:"" ~stderr outcome

let leaf = "t/a/b/f"
let titled path lines = "Storage configuration for " ^ path ^ ":\n" ^ lines

let () =
  let configured counts =
    List.map (fun (path, count) -> (path, Decoder_wire.Config (replicas count))) counts
  in
  ok "default" (titled leaf "  Replica count: 1\n") (Storage_info.run (world []) [ leaf ]);
  check_strings "lookups are asked for nearest first"
    [ "t/a/b/f"; "t/a/b"; "t/a"; "t" ] !asked;
  ok "maximum in the middle" (titled leaf "  Replica count: 5\n")
    (Storage_info.run
       (world (configured [ ("t", 2); ("t/a/b", 5); (leaf, 3) ]))
       [ leaf ]);
  ok "-1 in the middle sticks" (titled leaf "  Replica count: -1\n")
    (Storage_info.run
       (world (configured [ ("t", 2); ("t/a/b", -1); (leaf, 3) ]))
       [ leaf ]);
  ok "the header keeps the spelling typed" (titled "./t//a/./b/" "  Replica count: 5\n")
    (Storage_info.run
       (world (configured [ ("t", 2); ("t/a/b", 5) ]))
       [ "./t//a/./b/" ]);
  ok "dot consults nothing, so the decoder is not run" (titled "." "  Replica count: 1\n")
    (Storage_info.run (decoding (Error (Storage_info.Decoder_failed "must not run"))) [ "." ]);
  let open Py_value in
  ok "every field"
    (titled leaf
       "  Replica count: 3\n\
       \  Preferred backends: m0, m1\n\
       \  Encrypted: yes\n\
       \  Encryption backends: m1\n\
       \  Recomputable: yes\n\
       \  Recompute command: make it\n\
       \  Custom config: {'tier': 'archive'}\n")
    (Storage_info.run
       (world
          [
            ( "t",
              Decoder_wire.Config
                (config ~count:(Int "3")
                   ~preferred:(strings [ "m0"; "m1" ])
                   ~encrypted:(Bool true)
                   ~encryption:(strings [ "m1" ])
                   ~recomputable:(Bool true) ~command:(Str "make it")
                   ~custom:(Dict [ (Str "tier", Str "archive") ])
                   ()) );
          ])
       [ leaf ]);
  ok "backends and command hidden unless their flag is set"
    (titled leaf "  Replica count: 1\n")
    (Storage_info.run
       (world
          [
            ( "t",
              Decoder_wire.Config
                (config ~encryption:(strings [ "m1" ]) ~command:(Str "make a") ()) );
          ])
       [ leaf ]);
  ok "an empty command is not printed"
    (titled leaf "  Replica count: 1\n  Recomputable: yes\n")
    (Storage_info.run
       (world
          [ ("t", Decoder_wire.Config (config ~recomputable:(Bool true) ~command:(Str "") ())) ])
       [ leaf ])

let () =
  failed "missing path" 2
    (usage "Invalid value for 'PATH': Path 't/nope' does not exist.")
    (Storage_info.run (world ~missing:[ "t/nope" ] []) [ "t/nope" ]);
  failed "missing path with a single quote" 2
    (usage "Invalid value for 'PATH': Path \"it's\" does not exist.")
    (Storage_info.run (world ~missing:[ "it's" ] []) [ "it's" ]);
  failed "unreadable path" 2
    (usage "Invalid value for 'PATH': Path 't/a' is not readable.")
    (Storage_info.run (world ~unreadable:[ "t/a" ] []) [ "t/a" ]);
  failed "missing non-ASCII path" 70
    (slice "unimplemented: repr of a non-ASCII str")
    (Storage_info.run (world ~missing:[ "n\xc3\xb6pe" ] []) [ "n\xc3\xb6pe" ]);
  failed "no arguments" 2 (usage "Missing argument 'PATH'.")
    (Storage_info.run (world []) []);
  failed "one extra argument" 2
    (usage "Got unexpected extra argument (t/a/b)")
    (Storage_info.run (world []) [ "t/a"; "t/a/b" ]);
  failed "several extra arguments" 2
    (usage "Got unexpected extra arguments (t/a/b x y)")
    (Storage_info.run (world []) [ "t/a"; "t/a/b"; "x y" ]);
  failed "a missing path is reported before extra arguments" 2
    (usage "Invalid value for 'PATH': Path 't/nope' does not exist.")
    (Storage_info.run (world ~missing:[ "t/nope" ] []) [ "t/nope"; "t/a" ]);
  failed "an argument that is not UTF-8" 70
    (slice "unimplemented: an argument that is not UTF-8")
    (Storage_info.run (world []) [ "t/\xff" ]);
  failed "an argument that is not UTF-8 is refused even beside --help" 70
    (slice "unimplemented: an argument that is not UTF-8")
    (Storage_info.run unasked [ "--help"; "\xff" ])

(* Options. --help and an error in the options come before any path is
   looked at, so the world is not asked. *)
let () =
  ok "help" help (Storage_info.run unasked [ "--help" ]);
  ok "help beside a path and extra arguments" help
    (Storage_info.run unasked [ "t/nope"; "x"; "--help" ]);
  failed "an unknown option after the path" 2 (usage "No such option: -x")
    (Storage_info.run unasked [ "t/a"; "-x" ]);
  failed "an unknown option comes before help" 2
    (usage "No such option: --bogus")
    (Storage_info.run unasked [ "--help"; "--bogus" ]);
  failed "an unknown option close to help" 2
    (usage "No such option: --hel Did you mean --help?")
    (Storage_info.run unasked [ "--hel" ]);
  failed "a value given to help is reported without the usage lines" 2
    "Error: Option '--help' does not take a value.\n"
    (Storage_info.run unasked [ "--help=1" ]);
  failed "nothing but -- is a missing argument" 2
    (usage "Missing argument 'PATH'.")
    (Storage_info.run unasked [ "--" ]);
  failed "a single dash is a path" 2
    (usage "Invalid value for 'PATH': Path '-' does not exist.")
    (Storage_info.run (world ~missing:[ "-" ] []) [ "-" ]);
  failed "after --, what looks like an option is a path" 2
    (usage "Invalid value for 'PATH': Path '--help' does not exist.")
    (Storage_info.run (world ~missing:[ "--help" ] []) [ "--"; "--help" ]);
  failed "after --, what looks like an option is an extra argument" 2
    (usage "Got unexpected extra arguments (-x --)")
    (Storage_info.run (world []) [ "t/a"; "--"; "-x"; "--" ]);
  ok "a dashed path after --"
    (titled "-d/f" "  Replica count: 4\n")
    (Storage_info.run
       (world [ ("-d", Decoder_wire.Config (replicas 4)) ])
       [ "--"; "-d/f" ]);
  check_strings "a dashed path is looked up like any other" [ "-d/f"; "-d" ] !asked

(* click removes ANSI escape sequences unless it writes to a terminal, so an
   outcome that would contain one is refused; an escape that starts none is
   printed as it is. *)
let () =
  let ansi =
    slice
      "unimplemented: an ANSI escape sequence in the output (click removes it unless writing to a terminal)"
  in
  let commanded command =
    world
      [
        ( "t",
          Decoder_wire.Config
            (config ~recomputable:(Py_value.Bool true)
               ~command:(Py_value.Str command) ()) );
      ]
  in
  failed "an ANSI sequence in a value" 70 ansi
    (Storage_info.run (commanded "\x1b[31mmake\x1b[0m") [ leaf ]);
  failed "an ANSI sequence without parameters" 70 ansi
    (Storage_info.run (commanded "\x1b[K") [ leaf ]);
  failed "an ANSI sequence in the path" 70 ansi
    (Storage_info.run (world []) [ "t/\x1b[1mbold" ]);
  failed "an ANSI sequence in an extra argument" 70 ansi
    (Storage_info.run (world []) [ "t/a"; "\x1b[0m" ]);
  failed "an ANSI sequence in an unknown option" 70 ansi
    (Storage_info.run unasked [ "--\x1b[0m" ]);
  failed "an unknown short option is cut before the sequence is complete" 2
    (usage "No such option: -\x1b")
    (Storage_info.run unasked [ "-\x1b[0m" ]);
  ok "an escape that starts no sequence"
    (titled leaf
       "  Replica count: 1\n  Recomputable: yes\n  Recompute command: a\x1bb \x1b[31 \x1b[;?\n")
    (Storage_info.run (commanded "a\x1bb \x1b[31 \x1b[;?") [ leaf ]);
  failed "a missing path with an ANSI sequence is quoted, so nothing is removed" 2
    (usage "Invalid value for 'PATH': Path '\\x1b[1mnope' does not exist.")
    (Storage_info.run (world ~missing:[ "\x1b[1mnope" ] []) [ "\x1b[1mnope" ]);
  failed "escape control bytes in invalid config paths" 1
    (slice "invalid user.storage.config on t/\\027[1mx: the Python decoder raises TypeError")
    (Storage_info.run
       (world [ ("t/\x1b[1mx", Decoder_wire.Raised "TypeError") ])
       [ "t/\x1b[1mx" ])

let () =
  failed "the nearest raising config is the one reported" 1
    (slice "invalid user.storage.config on t/a/b/f: the Python decoder raises UnicodeDecodeError")
    (Storage_info.run
       (world
          [
            ("t", Decoder_wire.Raised "TypeError");
            (leaf, Decoder_wire.Raised "UnicodeDecodeError");
          ])
       [ leaf ]);
  failed "a raising config is reported before an unimplemented shape" 1
    (slice "invalid user.storage.config on t: the Python decoder raises TypeError")
    (Storage_info.run
       (world
          [
            ("t", Decoder_wire.Raised "TypeError");
            (leaf, Decoder_wire.Config (config ~count:(Py_value.Str "3") ()));
          ])
       [ leaf ]);
  failed "an unimplemented field shape" 70
    (slice "unimplemented: replica_count of type str")
    (Storage_info.run
       (world [ ("t", Decoder_wire.Config (config ~count:(Py_value.Str "3") ())) ])
       [ leaf ]);
  failed "an unimplemented custom value prints nothing" 70
    (slice "unimplemented: repr of float")
    (Storage_info.run
       (world
          [
            ( "t",
              Decoder_wire.Config
                (config
                   ~custom:
                     (Py_value.Dict [ (Py_value.Str "ratio", Py_value.Other "float") ])
                   ()) );
          ])
       [ leaf ]);
  failed "no decoder adapter" 70
    (slice
       "unimplemented: reading user.storage.config without a decoder adapter (set STORAGE_INFO_XATTR_DECODER)")
    (Storage_info.run (decoding (Error Storage_info.No_decoder)) [ leaf ]);
  failed "adapter diagnostics stay on one line" 71
    (slice "decoder adapter: bad\\npath\\027[2J")
    (Storage_info.run
       (decoding (Error (Storage_info.Decoder_failed "bad\npath\x1b[2J")))
       [ leaf ]);
  failed "the decoder adapter fails" 71
    (slice "decoder adapter: exited with status 3")
    (Storage_info.run
       (decoding (Error (Storage_info.Decoder_failed "exited with status 3")))
       [ leaf ]);
  failed "the decoder adapter breaks the format" 71
    (slice "decoder adapter: the stream does not start with the version 1 header")
    (Storage_info.run (decoding (Ok "nonsense")) [ leaf ]);
  failed "an exception must end the response" 71
    (slice "decoder adapter: data after decoder exception at byte 34")
    (Storage_info.run
       (decoding (Ok (stream [ Decoder_wire.Raised "TypeError"; Decoder_wire.Absent ])))
       [ "t/a" ]);
  failed "early decoder exception ends the walk" 1
    (slice "invalid user.storage.config on t/a/b: the Python decoder raises TypeError")
    (Storage_info.run
       (decoding (Ok (stream [ Decoder_wire.Absent; Decoder_wire.Raised "TypeError" ])))
       [ leaf ]);
  failed "the decoder adapter answers for too few paths" 71
    (slice "decoder adapter: 1 records for 4 paths")
    (Storage_info.run (decoding (Ok (stream [ Decoder_wire.Absent ]))) [ leaf ]);
  failed "a config that is not a FileConfig" 71
    (slice "decoder adapter: a config that is not the seven FileConfig fields")
    (Storage_info.run
       (world [ ("t", Decoder_wire.Config (Py_value.Dict [])) ])
       [ leaf ])

let () =
  if !failures > 0 then begin
    prerr_endline (Printf.sprintf "storage_info_test: %d of %d checks failed" !failures !checks);
    exit 1
  end
  else print_endline (Printf.sprintf "storage_info_test: %d checks passed" !checks)
