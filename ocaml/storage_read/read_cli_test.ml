open Read_cli

let check args expected =
  if parse args <> expected then
    failwith ("unexpected parse of " ^ String.concat " " (List.map (Printf.sprintf "%S") args))

let () =
  if diagnostic Unix.EIO <> "EIO" then failwith "expected symbolic EIO";
  let read off len = ["read"; "/a"; off; len; "/b"; "/c"] in
  check ["list"; "/"; "/b"; "/a"] (Some (List_dir ("/", ["/b"; "/a"])));
  check ["stat"; "/x"; "/a"; "/b"] (Some (Stat ("/x", ["/a"; "/b"])));
  check ["cat"; "/x"; "/a"] (Some (Cat ("/x", ["/a"])));
  check ["cat"; "/x"] None;
  check ["stat"; "/x"] None;
  check ["stat"; "/x"; "relative"] None;
  check (read "000" "0") (Some (Read ("/a", 0L, 0, ["/b"; "/c"])));
  check (read "9223372036854775807" "16777216")
    (Some (Read ("/a", Int64.max_int, 16_777_216, ["/b"; "/c"])));
  List.iter (fun token ->
      check (read token "1") None;
      check (read "0" token) None)
    [""; "-1"; "+1"; " 1"; "1 "; "1_0"; "0x10"; "0u1"; "1.5";
     "9223372036854775808"; "18446744073709551616"; String.make 20 '0'];
  check (read "0" "16777217") None;
  List.iter (fun args -> check args None)
    [[]; ["ls"; "/"; "/a"]; ["list"]; ["list"; "/"]; ["read"; "/"; "1"; "0"];
     ["read"; "/"; "1"; "/a"]; ["read"; "/"; "1"; "1"; "/a"; "relative"]];
  List.iter (fun path ->
      check ["stat"; path; "/r"] None;
      check ["list"; path; "/r"] None;
      check ["read"; "/a"; "0"; "1"; path] None)
    [""; "a"; "/.."; "/a/../b"; "/a\000b"; "/" ^ String.make 4095 'b'];
  let path = "/" ^ String.make 4094 'b' in
  let roots = List.init 128 (fun n -> "/" ^ string_of_int n) in
  check ("list" :: path :: roots) (Some (List_dir (path, roots)));
  check ("list" :: path :: "/extra" :: roots) None;
  print_endline "read_cli parsing passed"
