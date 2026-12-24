(* Synthetic members. Nothing in this test opens a path on the host. *)
let attrs st_kind st_ino st_size : Unix.LargeFile.stats =
  { st_dev = 0; st_ino; st_kind; st_perm = 0o755; st_nlink = 1;
    st_uid = 0; st_gid = 0; st_rdev = 0; st_size;
    st_atime = 0.; st_mtime = 0.; st_ctime = 0. }

let dir = attrs Unix.S_DIR 1 0L
let other_dir = attrs Unix.S_DIR 2 0L
let file = attrs Unix.S_REG 3 5000000000L
let roots = ["/left"; "/right"]

let error errno path = raise (Unix.Unix_error (errno, "fixture", path))
let check label condition = if not condition then failwith label

let expect_error label errno f =
  match f () with
  | exception Unix.Unix_error (actual, _, _) when actual = errno -> ()
  | exception exn -> failwith (label ^ ": " ^ Printexc.to_string exn)
  | _ -> failwith (label ^ ": expected " ^ Unix.error_message errno)

let stat root path =
  match root, path with
  | "/left", ("/" | "/nested") -> dir
  | "/right", ("/" | "/nested") -> other_dir
  | "/right", "/nested/only" -> file
  | _, "/nested/only/child" -> error Unix.ENOTDIR path
  | _, "/missing" | "/left", "/nested/only" -> error Unix.ENOENT path
  | _ -> failwith ("unexpected stat: " ^ root ^ " " ^ path)

let listdir root path =
  match root, path with
  | "/left", "/" ->
      ["."; ".."; "z"; ".storage.control.sock"; ".storage.mount.lock";
       "nested"; ".storage.rsync-tmp"; ".storage.repairs"; "x.storage.partial"]
  | "/right", "/" ->
      ["nested"; "a"; ".hidden"; "x.storage.partial.more"; ".storage.mount"]
  | "/left", "/nested" -> ["z"; "a\nb"]
  | "/right", "/nested" -> ["only"]
  | _ -> failwith ("unexpected listdir: " ^ root ^ " " ^ path)

let test_union () =
  let ls = Replica_union.listdir ~listdir ~stat roots in
  check "sorted union and exact filters"
    (ls "/" = [".hidden"; ".storage.mount"; "a"; "nested"; "x.storage.partial.more"; "z"]);
  check "nested" (ls "/nested" = ["a\nb"; "only"; "z"]);
  List.iter (fun path -> check path (ls path = []))
    ["/missing"; "/nested/only"; "/nested/only/child"]

let test_selection () =
  let resolve = Replica_union.resolve ~stat in
  check "first directory" (resolve roots "/nested" = ("/left", dir));
  check "configured order"
    (resolve (List.rev roots) "/nested" = ("/right", other_dir));
  check "only holder, exact large stat"
    (resolve roots "/nested/only" = ("/right", file));
  expect_error "absent" Unix.ENOENT (fun () -> resolve roots "/missing");
  expect_error "bad prefix" Unix.ENOTDIR (fun () -> resolve roots "/nested/only/child")

let test_failures () =
  let probe root path =
    match root with
    | "/down" -> error Unix.EHOSTUNREACH path
    | "/denied" -> error Unix.EACCES path
    | "/io" -> error Unix.EIO path
    | "/link" -> error Unix.ELOOP path
    | "/invalid" -> error Unix.EINVAL path
    | _ -> stat root path
  in
  let resolve roots = Replica_union.resolve ~stat:probe roots "/nested/only" in
  expect_error "I/O failure despite holder" Unix.EIO
    (fun () -> resolve ["/io"; "/right"]);
  expect_error "concrete before unreachable" Unix.EACCES
    (fun () -> resolve ["/down"; "/left"; "/denied"; "/io"]);
  expect_error "unreachable before missing" Unix.EHOSTUNREACH
    (fun () -> resolve ["/left"; "/down"]);
  expect_error "unreachable despite holder" Unix.EHOSTUNREACH
    (fun () -> resolve ["/right"; "/down"]);
  expect_error "link refusal" Unix.ELOOP (fun () -> resolve ["/right"; "/link"]);
  expect_error "invalid path" Unix.EINVAL (fun () -> resolve ["/invalid"; "/right"])

let test_inconclusive () =
  let probe root path =
    match root, path with
    | "/left", "/nested/only" -> error Unix.EACCES path
    | "/left", "/denied" -> error Unix.EACCES path
    | "/right", "/denied" -> dir
    | _ -> stat root path
  in
  let partial root path =
    if root = "/left" then error Unix.EIO path else listdir root path
  in
  let blocked _ _ = failwith "descended past an unresolved parent" in
  List.iter (fun order ->
    List.iter (fun lookup ->
      expect_error "denied peer may hide a second file" Unix.EACCES
        (fun () -> lookup ~stat:probe order "/nested/only");
      expect_error "denied peer may hide a file ancestor" Unix.EACCES
        (fun () -> lookup ~stat:probe order "/denied/child")
    ) [Replica_union.lookup; Replica_union.resolve];
    expect_error "inconclusive directory" Unix.EACCES
      (fun () -> Replica_union.listdir ~listdir:blocked ~stat:probe order "/denied");
    expect_error "inconclusive file" Unix.EACCES
      (fun () -> Replica_union.listdir ~listdir:blocked ~stat:probe order "/nested/only");
    expect_error "incomplete listing" Unix.EIO
      (fun () -> Replica_union.listdir ~listdir:partial ~stat order "/nested")
  ) [roots; List.rev roots];
  check "all directories confirmed empty"
    (Replica_union.listdir ~listdir:(fun _ _ -> []) ~stat roots "/" = []);
  let denied _ path = error Unix.EACCES path in
  expect_error "every opendir denied" Unix.EACCES
    (fun () -> Replica_union.listdir ~listdir:denied ~stat roots "/");
  let vanished _ path = error Unix.ENOENT path in
  expect_error "confirmed directory disappeared before opendir" Unix.ENOENT
    (fun () -> Replica_union.listdir ~listdir:vanished ~stat roots "/")

let test_collisions () =
  let collision label left right =
    let stat root path =
      match path with
      | "/" -> dir
      | "/both" -> if root = "/left" then left else right
      | _ -> failwith path
    in
    let listdir _ _ = ["both"] in
    let ls = Replica_union.listdir ~listdir ~stat roots in
    expect_error (label ^ " lookup") Unix.EEXIST
      (fun () -> Replica_union.resolve ~stat roots "/both");
    expect_error (label ^ " parent") Unix.EEXIST (fun () -> ls "/");
    expect_error (label ^ " direct") Unix.EEXIST (fun () -> ls "/both")
  in
  collision "equal size" file (attrs Unix.S_REG 4 file.st_size);
  collision "size split" file (attrs Unix.S_REG 5 1L);
  collision "file over directory" file dir;
  collision "directory over file" dir file

let test_lookup_paths () =
  let unexpected _ _ = failwith "invalid path reached stat" in
  List.iter (fun path ->
    expect_error (String.escaped path) Unix.EINVAL
      (fun () -> Replica_union.lookup ~stat:unexpected roots path)
  ) [""; "relative"; "/.."; "/nested/../only"; "/missing/.."; "/nested/only\000"];
  let lookup = Replica_union.lookup ~stat roots in
  check "root" (lookup "///./" = ("/left", dir));
  check "normalized path" (lookup "//nested/./only//" = ("/right", file));
  check "directory order after descent"
    (Replica_union.lookup ~stat (List.rev roots) "/nested" = ("/right", other_dir));
  expect_error "missing ancestor" Unix.ENOENT (fun () -> lookup "/missing/child");
  let no_descent root path =
    if path = "/nested/only/child" then failwith "descended through file";
    stat root path
  in
  expect_error "file ancestor" Unix.ENOTDIR
    (fun () -> Replica_union.lookup ~stat:no_descent roots "/nested/only/child")

let test_lookup_holders () =
  let candidates = ["/left"; "/right"] in
  let probe root path =
    match root, path with
    | "/absent", "/" -> error Unix.ENOENT path
    | _, "/" -> dir
    | ("/left" | "/right"), "/shared" -> dir
    | "/left", "/shared/sub" -> error Unix.ENOENT path
    | "/right", "/shared/sub" -> other_dir
    | "/right", "/shared/sub/..data" -> file
    | "/right", "/shared/sub/gone" -> error Unix.ENOENT path
    | _ -> failwith ("ineligible probe: " ^ root ^ " " ^ path)
  in
  expect_error "a missing replica root is not an empty replica" Unix.ENOENT
    (fun () -> Replica_union.lookup ~stat:probe ("/absent" :: candidates) "/shared");
  let lookup = Replica_union.lookup ~stat:probe candidates in
  check "only viable chain" (lookup "/shared/sub/..data" = ("/right", file));
  expect_error "missing leaf" Unix.ENOENT (fun () -> lookup "/shared/sub/gone");
  let list root path =
    if root <> "/right" || path <> "/shared/sub" then failwith "ineligible listing";
    ["..data"]
  in
  check "list only confirmed holders"
    (Replica_union.listdir ~listdir:list ~stat:probe candidates "/shared//./sub/" = ["..data"])

let test_lookup_stops () =
  let stop label left right errno =
    let probe root path =
      match path with
      | "/" | "/a" -> dir
      | "/a/b" -> if root = "/left" then left else right
      | _ -> failwith ("descended through " ^ label)
    in
    let path = "/a/b/child" in
    expect_error label errno (fun () -> Replica_union.lookup ~stat:probe roots path);
    expect_error label errno (fun () -> Replica_union.resolve ~stat:probe roots path);
    expect_error label errno (fun () -> Replica_union.listdir ~listdir ~stat:probe roots path)
  in
  stop "file before directory" file dir Unix.EEXIST;
  stop "directory before file" dir file Unix.EEXIST;
  stop "link" dir (attrs Unix.S_LNK 4 0L) Unix.ELOOP;
  stop "special file" (attrs Unix.S_FIFO 5 0L) dir Unix.EINVAL;
  let denied root path =
    match path with
    | "/" -> dir
    | "/a" -> error (if root = "/left" then Unix.EACCES else Unix.ENOENT) path
    | _ -> failwith "descended without a directory"
  in
  expect_error "failed parent" Unix.EACCES
    (fun () -> Replica_union.lookup ~stat:denied roots "/a/child");
  let duplicate _ path = if path = "/" then dir else file in
  expect_error "ambiguous leaf" Unix.EEXIST
    (fun () -> Replica_union.lookup ~stat:duplicate roots "/both")

let () =
  test_union ();
  test_selection ();
  test_failures ();
  test_inconclusive ();
  test_collisions ();
  test_lookup_paths ();
  test_lookup_holders ();
  test_lookup_stops ();
  print_endline "replica_union tests passed"
