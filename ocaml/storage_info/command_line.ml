type t = Help | Positional of string list

type problem =
  | No_such_option of { name : string; close_to_help : bool }
  | Help_given_a_value

let help_option = "--help"

let characters text =
  let rec from index collected =
    if index >= String.length text then List.rev collected
    else
      let decoded = String.get_utf_8_uchar text index in
      from
        (index + Uchar.utf_decode_length decoded)
        (Uchar.utf_decode_uchar decoded :: collected)
  in
  Array.of_list (from 0 [])

(* The total size of difflib's matching blocks for a.(alo) .. a.(ahi - 1) and
   b.(blo) .. b.(bhi - 1): the longest block the two have in common, then
   the same again to its left and to its right. Of several longest blocks
   difflib takes the one that starts earliest in a, and of those the one
   that starts earliest in b, which is the first this loop comes to. *)
let rec matched a b alo ahi blo bhi =
  let best_a = ref alo and best_b = ref blo and best_size = ref 0 in
  (* ending.(j - blo + 1) is the length of the common block that ends with
     b.(j) and with the element of a before the current one. *)
  let ending = ref (Array.make (bhi - blo + 1) 0) in
  for i = alo to ahi - 1 do
    let ending_here = Array.make (bhi - blo + 1) 0 in
    for j = blo to bhi - 1 do
      if Uchar.equal a.(i) b.(j) then begin
        let size = !ending.(j - blo) + 1 in
        ending_here.(j - blo + 1) <- size;
        if size > !best_size then begin
          best_a := i - size + 1;
          best_b := j - size + 1;
          best_size := size
        end
      end
    done;
    ending := ending_here
  done;
  let i = !best_a and j = !best_b and size = !best_size in
  if size = 0 then 0
  else
    let left = if alo < i && blo < j then matched a b alo i blo j else 0 in
    let right =
      if i + size < ahi && j + size < bhi then
        matched a b (i + size) ahi (j + size) bhi
      else 0
    in
    left + size + right

(* difflib.get_close_matches(name, ["--help"]) finds --help: the ratio of
   SequenceMatcher(None, "--help", name), twice the matched characters over
   the characters of both, is at least 0.6. The division is the same
   double-precision one, so a ratio of exactly 0.6 falls the same way.

   From 200 characters on, difflib leaves the commonest characters of name
   out of the search for blocks, and this does not. No such name is close
   either way: at most the six characters of --help match, and 12 / 206 is
   below 0.6. *)
let close_to_help name =
  let a = characters help_option and b = characters name in
  let total = Array.length a + Array.length b in
  let blocks = matched a b 0 (Array.length a) 0 (Array.length b) in
  2.0 *. float_of_int blocks /. float_of_int total >= 0.6

(* click's _process_opts for an argument that begins with '-' and is longer
   than that. A long option is tried first, the argument up to any '=';
   only an argument with a single dash is then read as short options, the
   first of which is already unknown. *)
let option argument =
  let name, valued =
    match String.index_opt argument '=' with
    | Some equals -> (String.sub argument 0 equals, true)
    | None -> (argument, false)
  in
  if name = help_option then
    if valued then Error Help_given_a_value else Ok ()
  else if String.starts_with ~prefix:"--" argument then
    Error (No_such_option { name; close_to_help = close_to_help name })
  else
    let first = String.get_utf_8_uchar argument 1 in
    let name = String.sub argument 0 (1 + Uchar.utf_decode_length first) in
    Error (No_such_option { name; close_to_help = false })

let is_option argument = String.length argument > 1 && argument.[0] = '-'

let parse arguments =
  (* [positional] is in reverse; [rest] is what follows a bare "--". *)
  let sorted positional help_given rest =
    if help_given then Help else Positional (List.rev_append positional rest)
  in
  let rec scan positional help_given = function
    | [] -> Ok (sorted positional help_given [])
    | "--" :: rest -> Ok (sorted positional help_given rest)
    | argument :: rest when is_option argument -> (
        match option argument with
        | Ok () -> scan positional true rest
        | Error problem -> Error problem)
    | argument :: rest -> scan (argument :: positional) help_given rest
  in
  scan [] false arguments
