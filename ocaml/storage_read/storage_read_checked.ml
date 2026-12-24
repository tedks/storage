(* Match the C primitive to the Unix library used by this executable. *)
external next : Unix.dir_handle -> string = "storage_read_dir_entry"

let () =
  let listdir = Local_replica.listdir_using next in
  exit (Read_cli.run ~listdir (List.tl (Array.to_list Sys.argv)))
