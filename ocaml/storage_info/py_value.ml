type t =
  | None_
  | Bool of bool
  | Int of string
  | Str of string
  | List of t list
  | Dict of (t * t) list
  | Other of string

let type_name = function
  | None_ -> "NoneType"
  | Bool _ -> "bool"
  | Int _ -> "int"
  | Str _ -> "str"
  | List _ -> "list"
  | Dict _ -> "dict"
  | Other name -> name

let is_ascii text =
  let rec from index =
    index = String.length text
    || (Char.code text.[index] < 0x80 && from (index + 1))
  in
  from 0

(* CPython's unicode_repr, restricted to ASCII: double quotes only when the
   text has a single quote and no double quote; backslash, the quote in use,
   tab, newline and carriage return escaped by name, the other control
   characters as two lowercase hex digits. *)
let repr_str text =
  if not (is_ascii text) then Error "repr of a non-ASCII str"
  else begin
    let quote =
      if String.contains text '\'' && not (String.contains text '"') then '"'
      else '\''
    in
    let buffer = Buffer.create (String.length text + 2) in
    Buffer.add_char buffer quote;
    String.iter
      (fun character ->
        if character = quote || character = '\\' then begin
          Buffer.add_char buffer '\\';
          Buffer.add_char buffer character
        end
        else if character = '\t' then Buffer.add_string buffer "\\t"
        else if character = '\n' then Buffer.add_string buffer "\\n"
        else if character = '\r' then Buffer.add_string buffer "\\r"
        else if character < ' ' || character = '\x7f' then
          Buffer.add_string buffer
            (Printf.sprintf "\\x%02x" (Char.code character))
        else Buffer.add_char buffer character)
      text;
    Buffer.add_char buffer quote;
    Ok (Buffer.contents buffer)
  end

let rec repr = function
  | None_ -> Ok "None"
  | Bool true -> Ok "True"
  | Bool false -> Ok "False"
  | Int digits -> Ok digits
  | Str text -> repr_str text
  | List items -> (
      match repr_items [] items with
      | Ok parts -> Ok ("[" ^ String.concat ", " parts ^ "]")
      | Error what -> Error what)
  | Dict pairs -> (
      match repr_pairs [] pairs with
      | Ok parts -> Ok ("{" ^ String.concat ", " parts ^ "}")
      | Error what -> Error what)
  | Other name -> Error ("repr of " ^ name)

and repr_items rendered = function
  | [] -> Ok (List.rev rendered)
  | item :: rest -> (
      match repr item with
      | Ok text -> repr_items (text :: rendered) rest
      | Error what -> Error what)

and repr_pairs rendered = function
  | [] -> Ok (List.rev rendered)
  | (key, value) :: rest -> (
      match (repr key, repr value) with
      | Ok key_text, Ok value_text ->
          repr_pairs ((key_text ^ ": " ^ value_text) :: rendered) rest
      | Error what, _ | Ok _, Error what -> Error what)
