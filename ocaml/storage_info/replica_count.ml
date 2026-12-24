(* Storage FileConfig defaults to one replica. A request for all members
   anywhere in the ancestor chain takes precedence over every finite count. *)
let inherit_counts counts =
  let merge inherited requested =
    if inherited = -1 || requested = -1 then -1
    else max inherited requested
  in
  List.fold_left merge 1 counts
