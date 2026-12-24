(* Foreground only, with stable, trusted directory trees. Reject accidental
   recursion and covering existing files before handing control to FUSE. *)
external run : string -> bool -> int = "storage_mount_run"

let serve state =
  Fun.protect ~finally:(fun () -> Mount_ops.shutdown state) (fun () ->
    Callback.register "storage_getattr" (Mount_ops.getattr state);
    Callback.register "storage_fgetattr" (Mount_ops.fgetattr state);
    Callback.register "storage_readdir" (Mount_ops.readdir state);
    Callback.register "storage_open_file" (fun path access mode truncate ->
        let access = match access with
          | 0 -> Mount_ops.Read | 1 -> Mount_ops.Write | _ -> Mount_ops.Both in
        let create = if mode < 0 then None else Some mode in
        Mount_ops.open_as state path access create truncate);
    Callback.register "storage_write" (Mount_ops.write state);
    Callback.register "storage_truncate" (Mount_ops.truncate state);
    Callback.register "storage_ftruncate" (Mount_ops.ftruncate state);
    Callback.register "storage_fsync" (Mount_ops.fsync state);
    Callback.register "storage_read" (Mount_ops.read state);
    Callback.register "storage_release" (Mount_ops.release state);
    run (Mount_ops.mountpoint state) (Mount_ops.writable state))

let () =
  let error msg = prerr_endline ("storage_mount: " ^ msg); 1 in
  let usage = "usage: storage_mount MOUNTPOINT ROOT [ROOT ...] | --scratch MOUNTPOINT EMPTY_ROOT" in
  exit (try
    match Array.to_list Sys.argv with
    | [_; "--scratch"; target; root] -> serve (Mount_ops.prepare_scratch target root)
    | _ :: "--scratch" :: _ -> error usage
    | _ :: target :: (_ :: _ as members) -> serve (Mount_ops.prepare target members)
    | _ -> error usage
  with
  | Invalid_argument msg -> error msg
  | Unix.Unix_error (code, op, _) -> error (op ^ ": " ^ Unix.error_message code))
