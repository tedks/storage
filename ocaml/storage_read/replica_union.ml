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

(* Like a cold kernel lookup, prefer a successful probe, then the first
   concrete error over an unreachable member, then ENOENT. Never mask a
   callback's path or symlink refusal. Inspect later holders too: without
   verified checksums even equal-sized files are ambiguous. *)
let resolve ~stat (roots : string list) path =
  let rec loop found failure = function
    | [] ->
        (match found, failure with
         | Some choice, _ -> choice
         | None, Some exn -> raise exn
         | None, None -> raise (Unix.Unix_error (Unix.ENOENT, "resolve", path)))
    | root :: rest ->
        match stat root path with
        | (st : Unix.LargeFile.stats) ->
            (match found with
             | None -> loop (Some (root, st)) failure rest
             | Some (_, first) ->
                 if first.Unix.LargeFile.st_kind <> Unix.S_DIR
                    || st.st_kind <> Unix.S_DIR then conflict path;
                 loop found failure rest)
        | exception Unix.Unix_error (Unix.ENOENT, _, _) -> loop found failure rest
        | exception (Unix.Unix_error ((Unix.ELOOP | Unix.EINVAL), _, _) as exn) ->
            raise exn
        | exception (Unix.Unix_error _ as exn) ->
            let failure =
              match failure with
              | None | Some (Unix.Unix_error (Unix.EHOSTUNREACH, _, _)) -> Some exn
              | _ -> failure
            in
            loop found failure rest
  in
  loop None None roots

module Names = Map.Make (String)

(* LocalBackend lists missing paths and non-directories as empty. As in
   NamespaceService, merge successful listings, dropping synthetic dots
   and internal artifacts. Only repeated names need child stats. *)
let listdir ~listdir ~stat roots path =
  match resolve ~stat roots path with
  | exception Unix.Unix_error ((Unix.ENOENT | Unix.ENOTDIR), _, _) -> []
  | _, st when st.st_kind <> Unix.S_DIR -> []
  | _ ->
      let add_member names root =
        match listdir root path with
        | exception (Unix.Unix_error ((Unix.ELOOP | Unix.EINVAL), _, _) as exn) ->
            raise exn
        | exception Unix.Unix_error _ -> names
        | entries ->
            List.fold_left (fun names name ->
              if not (visible name) then names
              else Names.update name (function
                | None -> Some [root]
                | Some owners -> Some (root :: owners)) names
            ) names entries
      in
      let names = List.fold_left add_member Names.empty roots in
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
