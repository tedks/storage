(* Linux native test. All files belong to Bazel's disposable TEST_TMPDIR.
   Replacement and truncation fixtures mutate only their own open files. *)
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
  put "current" "old\000bytes";
  put "replacement" "new";
  Out_channel.with_open_bin (at "sparse") (fun out ->
      LargeFile.seek_out out high;
      output_string out "end");
  Unix.symlink "sub" (at "alias");
  Unix.symlink "sub/data" (at "link");
  Unix.symlink "absent" (at "dangling");
  Unix.mkfifo (at "pipe") 0o600

let test_directory_cleanup root =
  let captured = ref None in
  let fail_read dir =
    captured := Some dir;
    raise (Unix.Unix_error (Unix.EIO, "readdir", ""))
  in
  expect_error "propagate directory failure" Unix.EIO
    (fun () -> R.listdir_using fail_read root "/sub");
  let dir = Option.get !captured in
  expect_error "directory closed after failure" Unix.EBADF
    (fun () -> Unix.readdir dir)

let test_generation root =
  R.with_reader root "/current" (fun old ->
      let before = R.reader_stats old in
      check "old initial range" (R.read_range old 4L 2 = "by");
      Unix.rename (Filename.concat root "replacement") (Filename.concat root "current");
      R.with_reader root "/current" (fun fresh ->
          let prior = R.reader_stats old and now = R.reader_stats fresh in
          check "old descriptor still names unlinked inode"
            (prior.st_ino = before.st_ino && prior.st_nlink = 0 && prior.st_size = 9L);
          check "new descriptor names replacement"
            (now.st_ino <> prior.st_ino && now.st_size = 3L);
          check "new short range" (R.read_range fresh 1L 10 = "ew");
          check "old tail past new EOF" (R.read_range old 6L 10 = "tes");
          check "new EOF" (R.read_range fresh 3L 10 = "");
          check "old EOF" (R.read_range old 9L 10 = "");
          check "new rewind" (R.read_range fresh 0L 3 = "new"));
      check "outer reader survives inner close"
        (R.read_range old 0L max_int = "old\000bytes");
      check "one-shot resolves anew" (R.read root "/current" 0L 9 = "new"))

let test_stream root data =
  let path = Filename.concat root "stream" in
  let replacement = path ^ "-new" in
  let put name bytes = Out_channel.with_open_bin name (fun out -> output_string out bytes) in
  put path data;
  put replacement "fresh";
  let seen = Buffer.create 0 in
  R.iter_chunks root "/stream" (fun bytes ->
      check "nonempty bounded chunk" (String.length bytes > 0 && String.length bytes <= 65536);
      if Buffer.length seen = 0 then Unix.rename replacement path;
      Buffer.add_string seen bytes);
  check "stream held old descriptor" (Buffer.contents seen = data);
  check "next open sees new file" (R.read root "/stream" 0L 10 = "fresh");
  R.iter_chunks root "/sub/.hidden" (fun _ -> failwith "empty file emitted bytes");
  put path data;
  expect_error "truncated stream" Unix.EIO (fun () ->
      R.iter_chunks root "/stream" (fun _ -> Unix.truncate path 0))

let test_lifetime root =
  (* Linux open returns the lowest free fd. In this single-threaded test
     observe that slot directly, so merely invalidating a leaked fd fails. *)
  let next_slot () =
    let fd = Unix.openfile (Filename.concat root "sub/data") [Unix.O_RDONLY] 0 in
    Unix.close fd;
    fd
  in
  let slot = next_slot () in
  let borrow f =
    R.with_reader root "/sub/data" (fun reader ->
        check "descriptor retained during callback" (next_slot () <> slot);
        f reader)
  in
  let returned = borrow Fun.id in
  check "close after return" (next_slot () = slot);
  let exception Exit_with of R.reader in
  let raised =
    try borrow (fun reader -> raise (Exit_with reader))
    with Exit_with reader -> reader
  in
  check "close after exception" (next_slot () = slot);
  R.with_reader root "/sub/line\n\255" (fun live ->
      check "slot occupied again" (next_slot () <> slot);
      List.iter (fun escaped ->
          expect_error "escaped fstat" Unix.EBADF (fun () -> R.reader_stats escaped);
          expect_error "escaped read" Unix.EBADF (fun () -> R.read_range escaped 0L 1);
          expect_error "escaped zero read" Unix.EBADF (fun () -> R.read_range escaped 0L 0))
        [returned; raised];
      check "reused descriptor still valid" (R.read_range live 0L 3 = "ok"))

let test_range_bounds root high =
  let path = "/sub/data" in
  R.with_reader root path (fun reader ->
      List.iter (fun count ->
          check "reader past seek limit" (R.read_range reader Int64.max_int count = "");
          check "one-shot past seek limit" (R.read root path Int64.max_int count = "");
          expect_error "past seek limit still opens" Unix.ENOENT
            (fun () -> R.read root "/missing" Int64.max_int count))
        [0; 1];
      check "read after extreme EOF" (R.read_range reader 0L 2 = "\000\017"));
  R.with_reader root "/sparse" (fun reader ->
      let range = R.read_range reader in
      expect_error "reader negative offset" Unix.EINVAL (fun () -> range (-1L) 1);
      expect_error "reader negative count" Unix.EINVAL (fun () -> range 0L (-1));
      expect_error "allocation limit" Unix.EOVERFLOW (fun () -> range 0L 16_777_217);
      check "maximum result" (String.length (range 0L 16_777_216) = 16_777_216);
      check "huge count clipped before allocation" (range high max_int = "end");
      check "huge count beyond EOF" (range (Int64.add high 4L) max_int = "");
      check "offset reset after EOF" (range (Int64.pred high) 2 = "\000e"))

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
  test_directory_cleanup root;
  test_stream root data;
  test_generation root;
  test_lifetime root;
  test_range_bounds root high;
  Printf.printf "Local_replica: %d checks passed\n%!" !checks
