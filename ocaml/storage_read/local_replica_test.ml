(* Linux native test. All files belong to Bazel's disposable TEST_TMPDIR.
   Build the fixture completely before asking Local_replica to inspect it. *)
module R = Local_replica

let checks = ref 0

let check name ok =
  incr checks;
  if not ok then failwith name

let expect_error name expected f =
  match f () with
  | exception Unix.Unix_error (actual, _, _) ->
      check (Printf.sprintf "%s: expected %s, got %s" name
               (Unix.error_message expected) (Unix.error_message actual))
        (expected = actual)
  | _ -> failwith (name ^ ": expected " ^ Unix.error_message expected)

let make_fixture root data high =
  let at = Filename.concat root in
  Unix.mkdir root 0o700;
  Unix.mkdir (at "sub") 0o700;
  let put name bytes =
    Out_channel.with_open_bin (at name) (fun out -> output_string out bytes)
  in
  put "sub/data" data;
  put "sub/.hidden" "";
  put "sub/line\n\255" "ok";
  Out_channel.with_open_bin (at "sparse") (fun out ->
      LargeFile.seek_out out high;
      output_string out "end");
  Unix.symlink "sub" (at "alias");
  Unix.symlink "sub/data" (at "link");
  Unix.symlink "absent" (at "dangling");
  Unix.mkfifo (at "pipe") 0o600

let () =
  let tmp = Unix.realpath (Sys.getenv "TEST_TMPDIR") in
  let root = Filename.concat tmp "replica" in
  let data = String.init 150013 (fun i -> Char.chr ((i * 17 + i / 257) mod 256)) in
  let high = 0x1_0000_0007L in
  make_fixture root data high;

  let path = "/sub/data" in
  let stat = R.stat root and list = R.listdir root and read = R.read root in
  check "root directory" ((stat "/").st_kind = Unix.S_DIR);
  check "file stat" (stat "///sub//./data/" =
      Unix.LargeFile.lstat (Filename.concat root "sub/data"));
  check "64-bit size" ((stat "/sparse").st_size = Int64.add high 3L);
  check "listing preserves byte names, excludes dots"
    (List.sort String.compare (list "//sub/./") = [".hidden"; "data"; "line\n\255"]);
  check "missing listing" (list "/missing" = []);
  check "file listing" (list path = []);
  check "non-directory prefix listing" (list "/sub/data/child" = []);
  check "empty file" (read "/sub/.hidden" 0L 10 = "");
  check "multiple reads, offset and final partial chunk"
    (read path 13L 140000 = String.sub data 13 140000);
  check "binary to EOF, huge count" (read path 0L max_int = data);
  check "short tail" (read path 150010L 9 = String.sub data 150010 3);
  check "at EOF" (read path 150013L 1 = "");
  check "past EOF" (read path high 1 = "");
  check "zero count" (read path 7L 0 = "");
  check "64-bit offset, hole and EOF" (read "/sparse" (Int64.pred high) 10 = "\000end");

  expect_error "missing stat" Unix.ENOENT (fun () -> stat "/missing");
  expect_error "zero count still opens" Unix.ENOENT (fun () -> read "/missing" 0L 0);
  expect_error "directory read" Unix.EISDIR (fun () -> read "/" 0L 0);
  expect_error "file as parent" Unix.ENOTDIR (fun () -> stat "/sub/data/x");
  expect_error "missing root" Unix.ENOENT (fun () -> R.listdir (root ^ "/missing") "/");
  expect_error "file root" Unix.ENOTDIR (fun () -> R.listdir (root ^ path) "/");
  expect_error "relative root" Unix.EINVAL (fun () -> R.stat "replica" "/");
  expect_error "parent in root" Unix.EINVAL (fun () -> R.stat (root ^ "/sub/..") "/");
  List.iter (fun bad ->
      expect_error ("invalid path " ^ String.escaped bad) Unix.EINVAL (fun () -> list bad))
    [""; "sub"; "/sub\000"; "/missing/../sub"; "/sub/.."];
  expect_error "negative offset" Unix.EINVAL (fun () -> read path (-1L) 1);
  expect_error "negative count" Unix.EINVAL (fun () -> read path 0L (-1));
  expect_error "link stat" Unix.ELOOP (fun () -> stat "/link");
  expect_error "dangling link" Unix.ELOOP (fun () -> list "/dangling");
  expect_error "directory link" Unix.ELOOP (fun () -> list "/alias/");
  expect_error "file link" Unix.ELOOP (fun () -> read "/link" 0L 1);
  expect_error "intermediate link" Unix.ELOOP (fun () -> read "/alias/data" 0L 1);
  expect_error "root ancestor link" Unix.ELOOP
    (fun () -> R.stat (root ^ "/alias/data") "/");
  expect_error "special file" Unix.EINVAL (fun () -> stat "/pipe");
  Printf.printf "Local_replica: %d checks passed\n%!" !checks
