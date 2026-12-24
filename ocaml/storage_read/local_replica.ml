(* Read-only LocalBackend subset for immutable fixtures. The component checks
   and subsequent opens are separate operations, unsafe under concurrent rename. *)
let fail error op path = raise (Unix.Unix_error (error, op, path))

let components path =
  if Filename.is_relative path || String.contains path '\000' then
    fail Unix.EINVAL "path" path;
  let parts = String.split_on_char '/' path in
  if List.mem ".." parts then fail Unix.EINVAL "path" path;
  (* Like pathlib, ignore surplus separators, trailing slash and ".". *)
  List.filter (fun part -> part <> "" && part <> ".") parts

let inspect path =
  let st = Unix.LargeFile.lstat path in
  match st.st_kind with
  | Unix.S_DIR | Unix.S_REG -> (path, st)
  | Unix.S_LNK -> fail Unix.ELOOP "lstat" path
  | _ -> fail Unix.EINVAL "lstat" path

let walk base path =
  List.fold_left
    (fun (parent, _) part -> inspect (Filename.concat parent part))
    base (components path)

let directory root =
  let path, st = walk (inspect "/") root in
  if st.st_kind <> Unix.S_DIR then fail Unix.ENOTDIR "root" root;
  (path, st)

let stat root path = snd (walk (directory root) path)

(* The iterator returns a name or raises End_of_file. Propagate any
   reported error so a partial scan cannot publish a successful result. *)
let names next path =
  let dir = Unix.opendir path in
  let rec collect acc =
    match next dir with
    | "." | ".." -> collect acc
    | name -> collect (name :: acc)
    | exception End_of_file -> List.rev acc
  in
  Fun.protect ~finally:(fun () -> Unix.closedir dir) (fun () -> collect [])

let listdir_using next root path =
  (* LocalBackend checks exists/is_dir before listdir. Invalid roots and
     errors from the listing itself must still surface. *)
  let base = directory root in
  match walk base path with
  | real, st -> if st.st_kind = Unix.S_DIR then names next real else []
  | exception Unix.Unix_error ((Unix.ENOENT | Unix.ENOTDIR), _, _) -> []

(* The pinned Unix.readdir can report a mid-scan failure as End_of_file.
   Use only on healthy fixtures. storage_read_checked supplies an
   errno-aware iterator instead. *)
let listdir = listdir_using Unix.readdir

let check_range path offset count =
  if offset < 0L || count < 0 then fail Unix.EINVAL "read" path

(* Keep the descriptor and lifetime flag abstract. Use with_reader unless
   ownership must span callbacks, in which case the owner must close it. *)
module Make_reader (Stat : sig
  type t
  val fstat : Unix.file_descr -> t
end) : sig
  type reader
  (* Takes ownership, including close. *)
  val adopt : string -> Unix.file_descr -> reader
  val open_reader : string -> string -> reader
  val close_reader : reader -> unit
  val with_reader : string -> string -> (reader -> 'a) -> 'a
  val sync : reader -> unit
  val reader_stats : reader -> Stat.t
  val read_range : reader -> int64 -> int -> string
end = struct
  type reader = { path : string; mutable fd : Unix.file_descr option }

  let adopt path fd = { path; fd = Some fd }

  let open_reader root path =
    let real, st = walk (directory root) path in
    if st.st_kind = Unix.S_DIR then fail Unix.EISDIR "read" path;
    let fd = Unix.openfile real [Unix.O_RDONLY; Unix.O_CLOEXEC] 0 in
    adopt path fd

  let close_reader reader =
    match reader.fd with
    | None -> ()
    | Some fd ->
        reader.fd <- None;
        Unix.close fd

  let with_reader root path f =
    let reader = open_reader root path in
    Fun.protect (fun () -> f reader) ~finally:(fun () -> close_reader reader)

  let descriptor reader =
    match reader.fd with
    | None -> fail Unix.EBADF "reader" reader.path
    | Some fd -> fd

  let sync reader = Unix.fsync (descriptor reader)
  let reader_stats reader = Stat.fstat (descriptor reader)

  (* Serialized calls only. Seek for each nonempty range, even after EOF.
     Both the size bound and the bytes follow the opened inode across rename. *)
  let read_range reader offset count =
    let fd = descriptor reader in
    check_range reader.path offset count;
    let size = (Unix.LargeFile.fstat fd).st_size in
    let available = Int64.max 0L (Int64.sub size offset) in
    let length = Int64.to_int (Int64.min available (Int64.of_int count)) in
    (* Bound each result to the CLI's 16 MiB even for a huge sparse extent. *)
    if length > 16_777_216 then fail Unix.EOVERFLOW "read" reader.path;
    (* A valid int64 offset beyond EOF can exceed the filesystem's seek limit. *)
    if length > 0 then ignore (Unix.LargeFile.lseek fd offset Unix.SEEK_SET);
    let bytes = Bytes.create length in
    let rec fill pos =
      if pos = length then Bytes.unsafe_to_string bytes
      else
        match Unix.read fd bytes pos (min 65536 (length - pos)) with
        | 0 -> Bytes.sub_string bytes 0 pos
        | n -> fill (pos + n)
        | exception Unix.Unix_error (Unix.EINTR, _, _) -> fill pos
    in
    fill 0
end

include Make_reader (struct
  type t = Unix.LargeFile.stats
  let fstat = Unix.LargeFile.fstat
end)

let read root path offset count =
  check_range path offset count;
  with_reader root path (fun reader -> read_range reader offset count)

(* Capture EOF once. Name replacement cannot redirect a live stream.
   A sink can already have received bytes when a later read fails. *)
let iter_chunks root path emit =
  with_reader root path (fun reader ->
      let size = (reader_stats reader).st_size in
      let rec copy offset =
        if offset < size then begin
          let count = Int64.to_int (Int64.min 65536L (Int64.sub size offset)) in
          let chunk = read_range reader offset count in
          if String.length chunk <> count then fail Unix.EIO "read" path;
          emit chunk;
          copy (Int64.add offset (Int64.of_int count))
        end
      in
      copy 0L)
