type t = {
  replica_count : int;
  preferred_backends : string list;
  encrypted : bool;
  encryption_backends : string list;
  recomputable : bool;
  recompute_cmd : string option;
  custom : (string * Py_value.t) list;
}

let default =
  {
    replica_count = 1;
    preferred_backends = [];
    encrypted = false;
    encryption_backends = [];
    recomputable = false;
    recompute_cmd = None;
    custom = [];
  }

type refusal = Malformed of string | Unimplemented of string

let ( let* ) = Result.bind

let unimplemented what = Error (Unimplemented what)

let wrong_type field value =
  unimplemented (field ^ " of type " ^ Py_value.type_name value)

let replica_count = function
  | Py_value.Int digits -> (
      match int_of_string_opt digits with
      | Some count -> Ok count
      | None -> unimplemented "replica_count outside the native integer range")
  | other -> wrong_type "replica_count" other

let strings field = function
  | Py_value.List items ->
      let rec collect collected = function
        | [] -> Ok (List.rev collected)
        | Py_value.Str text :: rest -> collect (text :: collected) rest
        | other :: _ ->
            unimplemented
              (field ^ " item of type " ^ Py_value.type_name other)
      in
      collect [] items
  | other -> wrong_type field other

let boolean field = function
  | Py_value.Bool flag -> Ok flag
  | other -> wrong_type field other

let optional_string field = function
  | Py_value.None_ -> Ok None
  | Py_value.Str text -> Ok (Some text)
  | other -> wrong_type field other

let custom = function
  | Py_value.Dict pairs ->
      let rec collect collected = function
        | [] -> Ok (List.rev collected)
        | (Py_value.Str key, value) :: rest ->
            collect ((key, value) :: collected) rest
        | (other, _) :: _ ->
            unimplemented ("custom key of type " ^ Py_value.type_name other)
      in
      collect [] pairs
  | other -> wrong_type "custom" other

let of_value = function
  | Py_value.Dict
      [
        (Py_value.Str "replica_count", count);
        (Py_value.Str "preferred_backends", preferred);
        (Py_value.Str "encrypted", encrypted);
        (Py_value.Str "encryption_backends", encryption);
        (Py_value.Str "recomputable", recomputable);
        (Py_value.Str "recompute_cmd", command);
        (Py_value.Str "custom", extra);
      ] ->
      let* replica_count = replica_count count in
      let* preferred_backends = strings "preferred_backends" preferred in
      let* encrypted = boolean "encrypted" encrypted in
      let* encryption_backends = strings "encryption_backends" encryption in
      let* recomputable = boolean "recomputable" recomputable in
      let* recompute_cmd = optional_string "recompute_cmd" command in
      let* custom = custom extra in
      Ok
        {
          replica_count;
          preferred_backends;
          encrypted;
          encryption_backends;
          recomputable;
          recompute_cmd;
          custom;
        }
  | _ -> Error (Malformed "a config that is not the seven FileConfig fields")

(* dict.update for one item: an existing key keeps its place and takes the
   new value; a new key goes last. *)
let update entries (key, value) =
  if List.mem_assoc key entries then
    List.map
      (fun (name, old) -> if name = key then (name, value) else (name, old))
      entries
  else entries @ [ (key, value) ]

let inherit_configs configs =
  let merge inherited config =
    {
      replica_count = inherited.replica_count;
      preferred_backends =
        (if config.preferred_backends <> [] then config.preferred_backends
         else inherited.preferred_backends);
      encrypted = inherited.encrypted || config.encrypted;
      encryption_backends =
        (if config.encryption_backends <> [] then config.encryption_backends
         else inherited.encryption_backends);
      recomputable = inherited.recomputable || config.recomputable;
      (* The command follows the last recomputable config, even when that
         config has none. *)
      recompute_cmd =
        (if config.recomputable then config.recompute_cmd
         else inherited.recompute_cmd);
      custom = List.fold_left update inherited.custom config.custom;
    }
  in
  let merged = List.fold_left merge default configs in
  {
    merged with
    replica_count =
      Replica_count.inherit_counts
        (List.map (fun config -> config.replica_count) configs);
  }
