(* The real world for Storage_info: the filesystem, and the decoder adapter
   named by STORAGE_INFO_XATTR_DECODER. *)

let exists path =
  match Unix.stat path with
  | _ -> true
  | exception Unix.Unix_error _ -> false

let readable path =
  match Unix.access path [ Unix.R_OK ] with
  | () -> true
  | exception Unix.Unix_error _ -> false

let run_decoder program paths =
  let read_end, write_end = Unix.pipe ~cloexec:true () in
  let pid =
    match
      Unix.create_process program
        (Array.of_list (program :: paths))
        Unix.stdin write_end Unix.stderr
    with
    | pid ->
        Unix.close write_end;
        pid
    | exception error ->
        Unix.close write_end;
        Unix.close read_end;
        raise error
  in
  let channel = Unix.in_channel_of_descr read_end in
  let stream =
    match In_channel.input_all channel with
    | data -> Ok data
    | exception Sys_error message -> Error message
  in
  (* Closing first means an adapter still writing ends instead of blocking. *)
  close_in_noerr channel;
  let failed what = Error (Storage_info.Decoder_failed (program ^ " " ^ what)) in
  match (stream, snd (Unix.waitpid [] pid)) with
  | Error message, _ -> failed ("could not be read: " ^ message)
  | Ok data, Unix.WEXITED 0 -> Ok data
  | Ok _, Unix.WEXITED status ->
      failed (Printf.sprintf "exited with status %d" status)
  | Ok _, Unix.WSIGNALED _ -> failed "was killed by a signal"
  | Ok _, Unix.WSTOPPED _ -> failed "was stopped by a signal"

let decode paths =
  match Sys.getenv_opt "STORAGE_INFO_XATTR_DECODER" with
  | None | Some "" -> Error Storage_info.No_decoder
  | Some program -> (
      match run_decoder program paths with
      | result -> result
      | exception Unix.Unix_error (error, call, _) ->
          Error
            (Storage_info.Decoder_failed
               (Printf.sprintf "%s: %s: %s" program call
                  (Unix.error_message error))))

let () =
  let world = { Storage_info.exists; readable; decode } in
  let arguments = List.tl (Array.to_list Sys.argv) in
  let outcome = Storage_info.run world arguments in
  let write outcome =
    print_string outcome.Storage_info.stdout;
    flush stdout;
    prerr_string outcome.Storage_info.stderr;
    flush stderr
  in
  (* Flushed here, so that a failed write is this status and not the
     runtime's own exit 2 for an uncaught exception, which is the usage
     error's status. *)
  match write outcome with
  | () -> exit outcome.Storage_info.status
  | exception Sys_error _ ->
      let failure = Storage_info.output_failed in
      (try
         prerr_string failure.Storage_info.stderr;
         flush stderr
       with Sys_error _ -> ());
      exit failure.Storage_info.status
