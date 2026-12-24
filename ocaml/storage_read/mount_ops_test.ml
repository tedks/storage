(* Exercise the callbacks directly, without a mount or any live member. *)
module M = Mount_ops

let checks = ref 0
let check name condition =
  incr checks;
  if not condition then failwith name

let ok name = function
  | Ok value -> incr checks; value
  | Error e -> failwith (name ^ ": " ^ Unix.error_message e)

let error name expected = function
  | Ok _ -> failwith (name ^ ": expected " ^ Unix.error_message expected)
  | Error e ->
      check (Printf.sprintf "%s: expected %s, got %s" name
               (Unix.error_message expected) (Unix.error_message e))
        (e = expected)

let put path bytes =
  Out_channel.with_open_bin path (fun out -> output_string out bytes)

let attrs path = Mount_stat.lstat path

(* Rejected plans never call the native mount loop. *)
let test_prepare tmp roots =
  let point = Filename.concat tmp "first-view" in
  Unix.mkdir point 0o700;
  let reject name expected target members =
    match M.prepare target members with
    | _ -> failwith name
    | exception Invalid_argument message -> check name (message = expected)
  in
  let member = List.hd roots in
  let overlap = "the mountpoint and members must be disjoint" in
  reject "empty union" "at least one member is required" point [];
  reject "same path" overlap point [point ^ "/."];
  reject "mount below member" overlap point [tmp];
  let child = Filename.concat point "nested" in
  Unix.mkdir child 0o700;
  reject "member below mount" overlap point [child];
  reject "nonempty point" "the mountpoint must be empty" point roots;
  Unix.rmdir child;
  reject "normalized duplicate" "duplicate member" point [member; member ^ "//."];
  let state = M.prepare (point ^ "//.") roots in
  check "canonical sibling mountpoint" (M.mountpoint state = point);
  state

let test_namespace state first second =
  let ls = M.readdir state and stat = M.getattr state and open_file = M.open_file state in
  check "first directory holder"
    (ok "getattr directory" (stat "/shared") = attrs (first "shared"));
  check "only file holder"
    (ok "getattr file" (stat "/shared/data") = attrs (second "shared/data"));
  check "merge, sort, preserve byte names, filter internal names and dots"
    (ok "readdir" (ls "/shared") = [|".hidden"; "data"; "line\n\255"; "sub"|]);
  check "empty directory" (ok "empty" (ls "/shared/sub") = [||]);
  error "missing" Unix.ENOENT (ls "/missing");
  error "file listing" Unix.ENOTDIR (ls "/shared/data");
  error "file prefix" Unix.ENOTDIR (stat "/shared/data/child");
  error "open directory" Unix.EISDIR (open_file "/shared");
  error "open missing" Unix.ENOENT (open_file "/missing");
  check "normalized stat"
    (stat "/shared//./data/." = stat "/shared/data");
  error "reserved prefix" Unix.ENOENT (stat "//./.storage.repairs");
  error "reserved child" Unix.ENOENT (open_file "/.storage.repairs/item");
  error "reserved listing" Unix.ENOENT (ls "/.storage.repairs");
  error "relative" Unix.EINVAL (stat "shared");
  error "parent" Unix.EINVAL (open_file "/shared/../shared/data");
  error "nul" Unix.EINVAL (ls "/shared\000");
  error "symlink" Unix.ELOOP (stat "/link");
  error "symlink ancestor" Unix.ELOOP (open_file "/link/data");
  error "symlink directory" Unix.ELOOP (ls "/link");
  error "duplicate file listing" Unix.EEXIST (ls "/duplicates");
  error "duplicate file" Unix.EEXIST (open_file "/duplicates/item");
  error "ambiguous ancestor" Unix.EEXIST (stat "/mixed/child")

(* Linux gives open the lowest free descriptor. Check both slots so a
   shutdown that closes only the first of two readers fails the test. *)
let slots path =
  let probe f =
    let fd = Unix.openfile path [Unix.O_RDONLY] 0 in
    Fun.protect ~finally:(fun () -> Unix.close fd) (fun () -> f fd)
  in
  probe (fun a -> probe (fun b -> (a, b)))

let test_handles state second =
  let path = "/shared/data" and file = second "shared/data" in
  let free = slots file in
  let open_file () = ok "open" (M.open_file state path) in
  let read h offset count = ok "read" (M.read state h offset count) in
  let original = attrs file in
  let old = open_file () in
  check "positive handle owns descriptor" (old > 0 && slots file <> free);
  check "binary prefix" (read old 0L 4 = "old\000");
  Unix.rename (second "replacement") file;
  let fresh = open_file () in
  check "independent handles" (fresh > 0 && fresh <> old);
  (* Unlink and the initial read can change ctime, link count and atime. *)
  let held = ok "old stat" (M.fgetattr state old) in
  check "held regular file strips set-ID" (held.mode = 0o100640);
  check "old fgetattr" (held.size = original.size && held.mode = original.mode
    && held.mtime = original.mtime && held.mtime_ns = original.mtime_ns);
  let replacement = attrs file in
  check "new getattr" (ok "new stat" (M.getattr state path) = replacement);
  check "new fgetattr" (ok "new handle stat" (M.fgetattr state fresh) = replacement);
  check "old tail beyond new EOF" (read old 4L 99 = "tail");
  check "new bytes" (read fresh 0L 99 = "new");
  check "zero length" (read old 1L 0 = "");
  check "EOF" (read fresh 3L 1 = "");
  check "past seek limit" (read old Int64.max_int 1 = "");
  error "negative offset" Unix.EINVAL (M.read state old (-1L) 1);
  error "negative length" Unix.EINVAL (M.read state old 0L (-1));
  check "rewind old" (read old 0L 8 = "old\000tail");
  ok "release old" (M.release state old);
  check "release returns descriptor" (fst (slots file) = fst free);
  let again = open_file () in
  check "no handle reuse" (again <> old && again <> fresh);
  error "stale read" Unix.EBADF (M.read state old 0L 0);
  error "stale fgetattr" Unix.EBADF (M.fgetattr state old);
  error "double release" Unix.EBADF (M.release state old);
  check "reused descriptor still live" (read again 1L 2 = "ew");
  check "other reader still live" (read fresh 0L 1 = "n");
  M.shutdown state;
  check "shutdown closed both descriptors" (slots file = free);
  error "read after shutdown" Unix.EBADF (M.read state fresh 0L 1);
  error "release after shutdown" Unix.EBADF (M.release state again);
  error "open after shutdown" Unix.EBADF (M.open_file state path)

let test_scratch tmp =
  let point = Filename.concat tmp "scratch-view" in
  let root = Filename.concat tmp "scratch" in
  Unix.mkdir point 0o700;
  Unix.mkdir root 0o700;
  let state = M.prepare_scratch point root in
  let create path = M.open_as state path M.Both (Some 0o600) false in
  Fun.protect ~finally:(fun () -> M.shutdown state) (fun () ->
    List.iter (fun name -> error name Unix.ENOENT (create name))
      ["/.storage.rsync-tmp"; "/.storage.mount.test"; "/.storage.control.sock";
       "/.storage.repairs"; "/example.storage.partial"; "/missing/child"];
    error "parent write" Unix.EINVAL (create "/../file");
    let handle = ok "create" (create "/file") in
    error "exclusive" Unix.EEXIST (create "/file");
    let read = ok "reader" (M.open_file state "/file") in
    error "read handle write" Unix.EBADF (M.write state read 0L "bad");
    error "read handle truncate" Unix.EBADF (M.ftruncate state read 1L);
    let name = Filename.concat root "file" in
    let saved = Filename.concat root "saved" in
    Unix.rename name saved;
    put name "replacement";
    error "replaced truncate" Unix.EPERM (M.truncate state "/file" 0L);
    error "replaced open" Unix.EPERM (M.open_as state "/file" M.Write None true);
    check "still held" (ok "write" (M.write state handle 0L "old") = 3);
    ok "sync" (M.fsync state handle);
    check "pinned read" (ok "read" (M.read state read 0L 4) = "old");
    check "replacement" (Local_replica.read root "/file" 0L 12 = "replacement");
    ok "close writer" (M.release state handle);
    error "stale write" Unix.EBADF (M.write state handle 0L "bad"));
  error "stopped create" Unix.EBADF (create "/extra")

let () =
  let tmp = Unix.realpath (Sys.getenv "TEST_TMPDIR") in
  let roots = List.map (Filename.concat tmp) ["first"; "second"] in
  List.iter (fun root ->
      Unix.mkdir root 0o700;
      let at = Filename.concat root in
      Unix.mkdir (at "shared") 0o700;
      Unix.mkdir (at "shared/sub") 0o700;
      Unix.mkdir (at "duplicates") 0o700;
      put (at "duplicates/item") "duplicate") roots;
  let first = Filename.concat (Filename.concat tmp "first") in
  let second = Filename.concat (Filename.concat tmp "second") in
  Unix.chmod (first "shared") 0o750;
  put (first "shared/line\n\255") "";
  put (first "shared/.storage.control.sock") "";
  Unix.mkdir (first ".storage.repairs") 0o700;
  put (first ".storage.repairs/item") "hidden";
  put (second "shared/.hidden") "";
  put (second "shared/data") "old\000tail";
  Unix.chmod (second "shared/data") 0o6640;
  put (second "replacement") "new";
  Unix.symlink "shared" (second "link");
  put (first "mixed") "";
  Unix.mkdir (second "mixed") 0o700;
  put (second "mixed/child") "";
  test_scratch tmp;
  let state = test_prepare tmp roots in
  error "readonly create" Unix.EROFS (M.open_as state "/new" M.Write (Some 0o600) false);
  Fun.protect ~finally:(fun () -> M.shutdown state) (fun () ->
      test_namespace state first second;
      test_handles state second);
  Printf.printf "Mount_ops: %d checks passed\n%!" !checks
