(* Foreground only, with stable, trusted directory trees. Reject accidental
   recursion and covering existing files before handing control to FUSE. *)
external run : string -> int = "storage_mount_run"
external next : Unix.dir_handle -> string = "storage_read_dir_entry"

let within parent path =
  parent = "/" || path = parent || String.starts_with ~prefix:(parent ^ "/") path

let serve target members =
  let directory path = fst (Local_replica.directory path) in
  let point = directory target in
  let roots = List.map directory members in
  if List.exists (fun root -> within root point || within point root) roots then
    invalid_arg "the mountpoint and members must be disjoint";
  if List.length roots <> List.length (List.sort_uniq String.compare roots) then
    invalid_arg "duplicate member";
  if Local_replica.names next point <> [] then
    invalid_arg "the mountpoint must be empty";
  let state = Mount_ops.create roots in
  Fun.protect ~finally:(fun () -> Mount_ops.shutdown state) (fun () ->
    Callback.register "storage_getattr" (Mount_ops.getattr state);
    Callback.register "storage_fgetattr" (Mount_ops.fgetattr state);
    Callback.register "storage_readdir" (Mount_ops.readdir state);
    Callback.register "storage_open_file" (Mount_ops.open_file state);
    Callback.register "storage_read" (Mount_ops.read state);
    Callback.register "storage_release" (Mount_ops.release state);
    run point)

let () =
  let error msg = prerr_endline ("storage_mount: " ^ msg); 1 in
  exit (match Array.to_list Sys.argv with
    | _ :: target :: (_ :: _ as members) ->
        (try serve target members with
         | Invalid_argument msg -> error msg
         | Unix.Unix_error (code, op, _) -> error (op ^ ": " ^ Unix.error_message code))
    | _ -> error "usage: storage_mount MOUNTPOINT ROOT [ROOT ...]")
