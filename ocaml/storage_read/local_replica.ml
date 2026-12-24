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

let names path =
  let dir = Unix.opendir path in
  let rec collect acc =
    match Unix.readdir dir with
    | "." | ".." -> collect acc
    | name -> collect (name :: acc)
    | exception End_of_file -> List.rev acc
  in
  Fun.protect ~finally:(fun () -> Unix.closedir dir) (fun () -> collect [])

let listdir root path =
  (* LocalBackend checks exists/is_dir before listdir. Invalid roots and
     errors from the listing itself must still surface. *)
  let base = directory root in
  match walk base path with
  | real, st -> if st.st_kind = Unix.S_DIR then names real else []
  | exception Unix.Unix_error ((Unix.ENOENT | Unix.ENOTDIR), _, _) -> []

let read root path offset count =
  if offset < 0L || count < 0 then fail Unix.EINVAL "read" path;
  let real, st = walk (directory root) path in
  if st.st_kind = Unix.S_DIR then fail Unix.EISDIR "read" path;
  let fd = Unix.openfile real [Unix.O_RDONLY; Unix.O_CLOEXEC] 0 in
  Fun.protect ~finally:(fun () -> Unix.close fd) (fun () ->
      ignore (Unix.LargeFile.lseek fd offset Unix.SEEK_SET);
      let available = Int64.max 0L (Int64.sub st.st_size offset) in
      let length = Int64.to_int (Int64.min available (Int64.of_int count)) in
      if length > Sys.max_string_length then fail Unix.EOVERFLOW "read" path;
      let bytes = Bytes.create length in
      let rec fill pos =
        if pos = length then Bytes.unsafe_to_string bytes
        else
          match Unix.read fd bytes pos (min 65536 (length - pos)) with
          | 0 -> Bytes.sub_string bytes 0 pos
          | n -> fill (pos + n)
          | exception Unix.Unix_error (Unix.EINTR, _, _) -> fill pos
      in
      fill 0)
