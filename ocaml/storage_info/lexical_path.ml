let leading_slashes path =
  let rec count index =
    if index < String.length path && path.[index] = '/' then count (index + 1)
    else index
  in
  count 0

let lookups path =
  let root =
    match leading_slashes path with 0 -> "" | 2 -> "//" | _ -> "/"
  in
  let components =
    List.filter
      (fun component -> component <> "" && component <> ".")
      (String.split_on_char '/' path)
  in
  (* [parent] is the spelling of the path built so far; it is empty only
     before the first component, because no component is empty. *)
  let rec extend nearest_first parent = function
    | [] -> nearest_first
    | component :: rest ->
        let here =
          if parent = "" then root ^ component else parent ^ "/" ^ component
        in
        extend (here :: nearest_first) here rest
  in
  extend [] "" components
