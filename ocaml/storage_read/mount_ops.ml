(* Single-threaded callbacks for preflighted local roots.
   Parents must remain stable. Regular leaves may be replaced atomically. *)
include (struct
  external next : Unix.dir_handle -> string = "storage_read_dir_entry"

  module Reader = Local_replica.Make_reader (Mount_stat)

  type file = { reader : Reader.reader; writer : Unix.file_descr option }
  type access = Read | Write | Both
  type scratch = { root : string; created : (string, int * int) Hashtbl.t }

  type t = {
    scratch : scratch option;
    point : string;
    roots : string list;
    files : (int, file) Hashtbl.t;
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
    { scratch = None; point; roots; files = Hashtbl.create 16; last_handle = 0; stopped = false }

  let prepare_scratch target member =
    let state = prepare target [member] in
    let root = List.hd state.roots in
    let st = Unix.LargeFile.lstat root in
    if st.st_uid <> Unix.geteuid () || st.st_perm <> 0o700 ||
       Local_replica.names next root <> [] then
      invalid_arg "scratch requires an empty, owned 0700 directory";
    { state with scratch = Some { root; created = Hashtbl.create 16 } }

  let writable state = Option.is_some state.scratch
  let mountpoint state = state.point

  let shutdown state =
    state.stopped <- true;
    Hashtbl.iter (fun _ { reader; _ } ->
        (* No release caller remains. A close failure must not strand others. *)
        try Reader.close_reader reader with Unix.Unix_error _ -> ())
      state.files;
    Hashtbl.clear state.files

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

  let fail code = Local_replica.fail code "scratch" ""

  (* The owner supplies an exclusive scratch tree. Never follow another
     name to write, even when a member is replaced between callbacks. *)
  let scratch_fd state path access create =
    let scratch = match state.scratch with
      | None -> fail Unix.EROFS
      | Some scratch -> scratch in
    let path = Path.name (Path.parse path) in
    if path = "/" then fail Unix.EISDIR;
    if Filename.dirname path <> "/" || not (Replica_union.visible (Filename.basename path))
    then fail Unix.ENOENT;
    let real = Filename.concat scratch.root path in
    let flags = match access with
      | Read -> Unix.O_RDONLY | Write -> Unix.O_WRONLY | Both -> Unix.O_RDWR in
    let extra, perm = match create with
      | Some mode -> [Unix.O_CREAT; Unix.O_EXCL], mode land 0o600
      | None ->
          let _, st = Local_replica.inspect real in
          if st.st_kind <> Unix.S_REG then fail Unix.EISDIR;
          [], 0 in
    let fd = Unix.openfile real (flags :: Unix.O_CLOEXEC :: Unix.O_NONBLOCK :: extra) perm in
    try
      let st = Unix.LargeFile.fstat fd in
      let identity = st.st_dev, st.st_ino in
      if st.st_kind <> Unix.S_REG || st.st_nlink <> 1 then fail Unix.EPERM;
      (match create with
       | Some _ -> Hashtbl.replace scratch.created path identity
       | None -> if Hashtbl.find_opt scratch.created path <> Some identity then
           fail Unix.EPERM);
      fd
    with exn -> Unix.close fd; raise exn

  let open_as state path access create truncate =
    call state (fun () ->
        if state.last_handle = max_int then fail Unix.EOVERFLOW;
        let handle = state.last_handle + 1 in
        let file =
          if access = Read && create = None && not truncate then
            let root, _ = lookup state (Path.parse path) in
            { reader = Reader.open_reader root path; writer = None }
          else begin
            if truncate && access = Read then fail Unix.EACCES;
            let fd = scratch_fd state path access create in
            try
              if truncate then Unix.LargeFile.ftruncate fd 0L;
              { reader = Reader.adopt path fd;
                writer = if access = Read then None else Some fd }
            with exn -> Unix.close fd; raise exn
          end in
        (try Hashtbl.add state.files handle file with exn ->
           Reader.close_reader file.reader; raise exn);
        state.last_handle <- handle;
        handle)

  let open_file state path = open_as state path Read None false

  let with_handle state handle f =
    call state (fun () ->
        match Hashtbl.find_opt state.files handle with
        | None -> raise (Unix.Unix_error (Unix.EBADF, "handle", ""))
        | Some file -> f file)

  let fgetattr state handle =
    with_handle state handle (fun file ->
        Reader.reader_stats file.reader)

  let read state handle offset count =
    with_handle state handle (fun file ->
        Reader.read_range file.reader offset count)

  let writer file = match file.writer with
    | Some fd -> fd
    | None -> fail Unix.EBADF

  (* FUSE supplies the position, including for append. The single-thread
     loop owns the descriptor offset. OCaml can split one FUSE request
     into multiple system calls. Report partial progress on a later fault. *)
  let write state handle offset bytes =
    with_handle state handle (fun file ->
        let fd = writer file in
        if offset < 0L then fail Unix.EINVAL;
        ignore (Unix.LargeFile.lseek fd offset Unix.SEEK_SET);
        let length = String.length bytes in
        let rec write_from pos =
          if pos = length then pos
          else
            match Unix.single_write_substring fd bytes pos (length - pos) with
            | 0 -> if pos = 0 then fail Unix.EIO else pos
            | n -> write_from (pos + n)
            | exception Unix.Unix_error (Unix.EINTR, _, _) -> write_from pos
            | exception Unix.Unix_error _ when pos > 0 -> pos
        in
        write_from 0)

  let truncate state path length =
    call state (fun () ->
        let fd = scratch_fd state path Write None in
        Fun.protect ~finally:(fun () -> Unix.close fd)
          (fun () -> Unix.LargeFile.ftruncate fd length))

  let ftruncate state handle length =
    with_handle state handle (fun file -> Unix.LargeFile.ftruncate (writer file) length)

  let fsync state handle =
    with_handle state handle (fun file -> Reader.sync file.reader)

  let release state handle =
    with_handle state handle (fun file ->
        Hashtbl.remove state.files handle;
        Reader.close_reader file.reader)
end : sig
  type t
  type access = Read | Write | Both
  val prepare_scratch : string -> string -> t
  val writable : t -> bool
  val open_as : t -> string -> access -> int option -> bool -> (int, Unix.error) result
  val write : t -> int -> int64 -> string -> (int, Unix.error) result
  val truncate : t -> string -> int64 -> (unit, Unix.error) result
  val ftruncate : t -> int -> int64 -> (unit, Unix.error) result
  val fsync : t -> int -> (unit, Unix.error) result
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
