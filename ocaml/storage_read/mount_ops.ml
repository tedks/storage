(* Single-threaded, read-only callbacks for preflighted local roots.
   Parents must remain stable. Regular leaves may be replaced atomically. *)
include (struct
  external next : Unix.dir_handle -> string = "storage_read_dir_entry"

  module Reader = Local_replica.Make_reader (Mount_stat)

  type t = {
    point : string;
    roots : string list;
    readers : (int, Reader.reader) Hashtbl.t;
    mutable last_handle : int;
    mutable stopped : bool;
  }

  (* Only a checked, nonempty member list can reach the callbacks.
     The caller must keep the directories stable after this check. *)
  let within parent path =
    parent = "/" || path = parent || String.starts_with ~prefix:(parent ^ "/") path

  let prepare target members =
    if members = [] then invalid_arg "at least one member is required";
    let directory path = fst (Local_replica.directory path) in
    let point = directory target in
    let roots = List.map directory members in
    if List.exists (fun root -> within root point || within point root) roots then
      invalid_arg "the mountpoint and members must be disjoint";
    if List.length roots <> List.length (List.sort_uniq String.compare roots) then
      invalid_arg "duplicate member";
    if Local_replica.names next point <> [] then
      invalid_arg "the mountpoint must be empty";
    { point; roots; readers = Hashtbl.create 16; last_handle = 0; stopped = false }

  let mountpoint state = state.point

  let shutdown state =
    state.stopped <- true;
    Hashtbl.iter (fun _ reader ->
        (* No release caller remains. A close failure must not strand others. *)
        try Reader.close_reader reader with Unix.Unix_error _ -> ())
      state.readers;
    Hashtbl.clear state.readers

  let call state f =
    if state.stopped then Error Unix.EBADF
    else
      try Ok (f ()) with
      | Unix.Unix_error (error, _, _)
      | Fun.Finally_raised (Unix.Unix_error (error, _, _)) -> Error error

  (* Only canonical, user-visible paths reach member selection. Like
     StorageFS, reserve the repair carrier at the virtual root only. *)
  module Path : sig
    type t
    val parse : string -> t
    val name : t -> string
  end = struct
    type t = string
    let parse path =
      match Local_replica.components path with
      | ".storage.repairs" :: _ ->
          raise (Unix.Unix_error (Unix.ENOENT, "lookup", path))
      | parts -> "/" ^ String.concat "/" parts
    let name path = path
  end

  let lookup state path =
    Replica_union.lookup ~stat:Local_replica.stat state.roots (Path.name path)

  let at_path state path f =
    call state (fun () ->
        let key = Path.parse path in
        let root, st = lookup state key in
        f (Path.name key) root st)

  let getattr state path =
    at_path state path (fun path root _ ->
        Mount_stat.lstat (Filename.concat root path))

  let readdir state path =
    at_path state path (fun path _ st ->
        (* The unmounted listing API returns [] for missing paths and files.
           The mount must distinguish both from an empty directory. *)
        if st.st_kind <> Unix.S_DIR then
          raise (Unix.Unix_error (Unix.ENOTDIR, "readdir", path));
        Replica_union.listdir ~listdir:(Local_replica.listdir_using next)
          ~stat:Local_replica.stat state.roots path
        |> Array.of_list)

  let open_file state path =
    at_path state path (fun path root _ ->
        (* Never let a stale handle alias a reused descriptor. *)
        if state.last_handle = max_int then
          raise (Unix.Unix_error (Unix.EOVERFLOW, "open", path));
        let handle = state.last_handle + 1 in
        let reader = Reader.open_reader root path in
        (try Hashtbl.add state.readers handle reader with exn ->
           Reader.close_reader reader;
           raise exn);
        state.last_handle <- handle;
        handle)

  let with_handle state handle f =
    call state (fun () ->
        match Hashtbl.find_opt state.readers handle with
        | None -> raise (Unix.Unix_error (Unix.EBADF, "handle", ""))
        | Some reader -> f reader)

  let fgetattr state handle =
    with_handle state handle (fun reader ->
        Reader.reader_stats reader)

  let read state handle offset count =
    with_handle state handle (fun reader ->
        Reader.read_range reader offset count)

  let release state handle =
    with_handle state handle (fun reader ->
        Hashtbl.remove state.readers handle;
        Reader.close_reader reader)
end : sig
  type t
  val prepare : string -> string list -> t
  val mountpoint : t -> string
  val shutdown : t -> unit
  val getattr : t -> string -> (Mount_stat.t, Unix.error) result
  val fgetattr : t -> int -> (Mount_stat.t, Unix.error) result
  val readdir : t -> string -> (string array, Unix.error) result
  val open_file : t -> string -> (int, Unix.error) result
  val read : t -> int -> int64 -> int -> (string, Unix.error) result
  val release : t -> int -> (unit, Unix.error) result
end)
