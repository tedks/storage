(* Cold, equal-priority local members, in configuration order. Callbacks
   validate absolute paths and operate on immutable files and directories.
   No index, cache, checksum history or backend-suffixed conflict views. *)

let visible = function
  | "." | ".." | ".storage.rsync-tmp" | ".storage.control.sock"
  | ".storage.repairs" -> false
  | name ->
      not (String.starts_with ~prefix:".storage.mount." name
           || String.ends_with ~suffix:".storage.partial" name)

let conflict path = raise (Unix.Unix_error (Unix.EEXIST, "replica_union", path))

(* Only ENOENT rules out a holder. An unreadable member may conceal a
   conflict, even when another member answers. Retain the Python preference
   for a concrete error over EHOSTUNREACH. *)
let select ~stat (roots : string list) path =
  let rec loop found unreachable = function
    | [] ->
        (match unreachable with
         | Some exn -> raise exn
         | None -> List.rev found)
    | root :: rest ->
        match stat root path with
        | (st : Unix.LargeFile.stats) ->
            (match found with
             | (_, prev) :: _ when prev.Unix.LargeFile.st_kind <> Unix.S_DIR
                                   || st.st_kind <> Unix.S_DIR -> conflict path
             | _ -> loop ((root, st) :: found) unreachable rest)
        | exception Unix.Unix_error (Unix.ENOENT, _, _) when path <> "/" ->
            loop found unreachable rest
        | exception (Unix.Unix_error (Unix.EHOSTUNREACH, _, _) as exn) ->
            loop found (Some exn) rest
  in
  loop [] None roots

(* Validate the entire virtual path before probing even its first member.
   LocalBackend joins with pathlib, so repeated separators, "." and trailing
   slashes disappear. The local read subset also forbids ".." and links. *)
let walk ~stat roots path =
  let fail errno at = raise (Unix.Unix_error (errno, "lookup", at)) in
  if Filename.is_relative path || String.contains path '\000' then
    fail Unix.EINVAL path;
  let parts = String.split_on_char '/' path in
  if List.mem ".." parts then fail Unix.EINVAL path;
  let ordinary root prefix =
    let st : Unix.LargeFile.stats = stat root prefix in
    match st.st_kind with
    | Unix.S_REG | Unix.S_DIR -> st
    | Unix.S_LNK -> fail Unix.ELOOP prefix
    | _ -> fail Unix.EINVAL prefix
  in
  (* Distinguish confirmed absence and file prefixes from callback errors.
     Only the former can safely produce an empty directory listing. *)
  let rec descend candidates prefix remaining =
    match select ~stat:ordinary candidates prefix with
    | [] -> `Missing prefix
    | ((_, st) as choice) :: _ as holders ->
        let owners = List.map fst holders in
        match remaining with
        | [] -> `Found (prefix, choice, owners)
        | _ when st.st_kind <> Unix.S_DIR -> `Not_directory prefix
        | name :: rest -> descend owners (Filename.concat prefix name) rest
  in
  descend roots "/" (List.filter (fun name -> name <> "" && name <> ".") parts)

let lookup ~stat roots path =
  match walk ~stat roots path with
  | `Missing at -> raise (Unix.Unix_error (Unix.ENOENT, "lookup", at))
  | `Not_directory at -> raise (Unix.Unix_error (Unix.ENOTDIR, "lookup", at))
  | `Found (_, choice, _) -> choice

let resolve = lookup

module Names = Map.Make (String)

(* LocalBackend lists missing paths and non-directories as empty. Every
   confirmed directory must list successfully to rule out hidden conflicts.
   Only repeated names need child stats. *)
let listdir ~listdir ~stat roots path =
  match walk ~stat roots path with
  | `Missing _ | `Not_directory _ -> []
  | `Found (_, (_, st), _) when st.st_kind <> Unix.S_DIR -> []
  | `Found (path, _, owners) ->
      let add_member names root =
        List.fold_left (fun names name ->
          if not (visible name) then names
          else Names.update name (function
            | None -> Some [root]
            | Some members -> Some (root :: members)) names
        ) names (listdir root path)
      in
      let names = List.fold_left add_member Names.empty owners in
      Names.bindings names |> List.map (fun (name, owners) ->
        (match owners with
         | _ :: _ :: _ ->
             let child = Filename.concat path name in
             List.iter (fun root ->
               if (stat root child).Unix.LargeFile.st_kind <> Unix.S_DIR then
                 conflict child
             ) owners
         | _ -> ());
        name)
