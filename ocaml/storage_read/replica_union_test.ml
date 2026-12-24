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
    ["/missing"; "/nested/only"; "/nested/only/child"];
  let partial root path =
    if root = "/left" then error Unix.EIO path else listdir root path
  in
  check "fresh successful member despite peer failure"
    (Replica_union.listdir ~listdir:partial ~stat roots "/nested" = ["only"])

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
  check "success after error" (resolve ["/io"; "/right"] = ("/right", file));
  expect_error "concrete before unreachable" Unix.EACCES
    (fun () -> resolve ["/down"; "/left"; "/denied"; "/io"]);
  expect_error "unreachable before missing" Unix.EHOSTUNREACH
    (fun () -> resolve ["/left"; "/down"]);
  expect_error "link refusal" Unix.ELOOP (fun () -> resolve ["/right"; "/link"]);
  expect_error "invalid path" Unix.EINVAL (fun () -> resolve ["/invalid"; "/right"])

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

let () =
  test_union ();
  test_selection ();
  test_failures ();
  test_collisions ();
  print_endline "replica_union tests passed"
