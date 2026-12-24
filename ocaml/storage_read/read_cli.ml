(* Standalone read-only probe for controlled local replicas. *)
type command =
  | List_dir of string * string list
  | Stat of string * string list
  | Cat of string * string list
  | Read of string * int64 * int * string list

let valid_path path =
  String.length path <= 4095
  && String.starts_with ~prefix:"/" path
  && not (String.contains path '\000')
  && not (List.mem ".." (String.split_on_char '/' path))

let valid_paths path roots =
  roots <> [] && List.length roots <= 128
  && valid_path path && List.for_all valid_path roots

(* OCaml's numeric parsers also accept signs, separators and base prefixes. *)
let decimal s =
  if s <> "" && String.length s <= 19
     && String.for_all (function '0' .. '9' -> true | _ -> false) s
  then Int64.of_string_opt s
  else None

let parse = function
  | "list" :: path :: roots when valid_paths path roots ->
      Some (List_dir (path, roots))
  | "stat" :: path :: roots when valid_paths path roots ->
      Some (Stat (path, roots))
  | "cat" :: path :: roots when valid_paths path roots ->
      Some (Cat (path, roots))
  | "read" :: path :: offset :: count :: roots when valid_paths path roots ->
      (match decimal offset, decimal count with
       | Some off, Some len when off >= 0L && len >= 0L && len <= 16_777_216L ->
           Some (Read (path, off, Int64.to_int len, roots))
       | _ -> None)
  | _ -> None

let execute ~listdir = function
  | List_dir (path, roots) ->
      Replica_union.listdir ~listdir ~stat:Local_replica.stat
        roots path
      |> List.iter (fun name -> output_string stdout name; output_char stdout '\000')
  | Stat (path, roots) ->
      let _, st = Replica_union.lookup ~stat:Local_replica.stat roots path in
      let kind = if st.st_kind = Unix.S_DIR then "directory" else "file" in
      Printf.printf "%s %04o %Ld %.17g\n" kind st.st_perm st.st_size st.st_mtime
  | Cat (path, roots) ->
      let root, _ = Replica_union.resolve ~stat:Local_replica.stat roots path in
      Local_replica.iter_chunks root path (output_string stdout)
  | Read (path, offset, count, roots) ->
      let root, _ = Replica_union.resolve ~stat:Local_replica.stat roots path in
      output_string stdout (Local_replica.read root path offset count)

let diagnostic = function
  | Unix.ENOENT -> "ENOENT"
  | Unix.EISDIR -> "EISDIR"
  | Unix.ENOTDIR -> "ENOTDIR"
  | Unix.ELOOP -> "ELOOP"
  | Unix.EEXIST -> "EEXIST"
  | Unix.EINVAL -> "EINVAL"
  | Unix.EACCES -> "EACCES"
  | Unix.EIO -> "EIO"
  | Unix.EHOSTUNREACH -> "EHOSTUNREACH"
  | Unix.ENAMETOOLONG -> "ENAMETOOLONG"
  | err -> Unix.error_message err

let run ?(listdir = Local_replica.listdir) args =
  match parse args with
  | None ->
      prerr_endline "usage: storage_read list PATH ROOT...\n       storage_read stat PATH ROOT...\n       storage_read cat PATH ROOT...\n       storage_read read PATH OFFSET COUNT ROOT...";
      2
  | Some command ->
      try
        execute ~listdir command;
        flush stdout;
        0
      with
      | Unix.Unix_error (err, _, _) ->
          prerr_endline ("storage_read: " ^ diagnostic err);
          1
      | Sys_error msg ->
          prerr_endline ("storage_read: " ^ msg);
          1
