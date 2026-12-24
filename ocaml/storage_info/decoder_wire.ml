type record = Absent | Config of Py_value.t | Raised of string

exception Violation of string

let header = "storage-info-wire 1\n"

let is_digit = function '0' .. '9' -> true | _ -> false

let parse stream =
  let length = String.length stream in
  let position = ref 0 in
  let fail what =
    raise (Violation (Printf.sprintf "%s at byte %d" what !position))
  in
  let next () =
    if !position >= length then fail "unexpected end of stream"
    else begin
      let character = stream.[!position] in
      incr position;
      character
    end
  in
  let expect wanted =
    if !position >= length || stream.[!position] <> wanted then
      fail (Printf.sprintf "expected %C" wanted)
    else incr position
  in
  (* Digits without a sign and without a leading zero, as Python's str(int)
     writes a non-negative int. *)
  let digits () =
    let start = !position in
    while !position < length && is_digit stream.[!position] do
      incr position
    done;
    let text = String.sub stream start (!position - start) in
    if text = "" then fail "expected a digit"
    else if String.length text > 1 && text.[0] = '0' then begin
      position := start;
      fail "number with a leading zero"
    end
    else text
  in
  (* A length or a count. Nine digits is far more than an xattr can hold
     and cannot overflow a native int. *)
  let count () =
    let text = digits () in
    if String.length text > 9 then fail "count too large"
    else begin
      expect ':';
      int_of_string text
    end
  in
  let counted_bytes () =
    let size = count () in
    if size > length - !position then
      fail "length runs past the end of the stream"
    else begin
      let text = String.sub stream !position size in
      position := !position + size;
      text
    end
  in
  let text what =
    let bytes = counted_bytes () in
    if String.is_valid_utf_8 bytes then bytes
    else fail (what ^ " that is not UTF-8")
  in
  (* What Python takes as one dict key: True is 1 and False is 0. A list or
     a dict cannot be a key at all. An unmodelled key has no identity here,
     so several may carry the same name. *)
  let key_identity = function
    | Py_value.None_ -> Some "n"
    | Py_value.Bool true -> Some "i1"
    | Py_value.Bool false -> Some "i0"
    | Py_value.Int digits -> Some ("i" ^ digits)
    | Py_value.Str key -> Some ("s" ^ key)
    | Py_value.Other _ -> None
    | Py_value.List _ | Py_value.Dict _ -> fail "dict key that Python cannot hash"
  in
  let integer () =
    let start = !position in
    if !position < length && stream.[!position] = '-' then incr position;
    let magnitude = digits () in
    let text = String.sub stream start (!position - start) in
    if magnitude = "0" && text <> "0" then fail "negative zero"
    else begin
      expect ';';
      Py_value.Int text
    end
  in
  let rec value () =
    match next () with
    | 'n' -> Py_value.None_
    | 't' -> Py_value.Bool true
    | 'f' -> Py_value.Bool false
    | 'i' -> integer ()
    | 's' -> Py_value.Str (text "str")
    | 'l' -> Py_value.List (items (count ()))
    | 'd' -> Py_value.Dict (pairs [] (count ()))
    | 'o' -> Py_value.Other (text "type name")
    | _ ->
        decr position;
        fail "unknown value tag"
  and items remaining =
    if remaining = 0 then []
    else begin
      let item = value () in
      item :: items (remaining - 1)
    end
  and pairs seen remaining =
    if remaining = 0 then []
    else begin
      let key = value () in
      let seen =
        match key_identity key with
        | None -> seen
        | Some identity ->
            if List.mem identity seen then fail "repeated dict key"
            else identity :: seen
      in
      let item = value () in
      (key, item) :: pairs seen (remaining - 1)
    end
  in
  let record () =
    let parsed =
      match next () with
      | 'A' -> Absent
      | 'C' -> (
          match value () with
          | Py_value.Dict _ as fields -> Config fields
          | _ -> fail "a config record that is not a dict")
      | 'E' ->
          expect 's';
          Raised (text "exception name")
      | _ ->
          decr position;
          fail "unknown record tag"
    in
    expect '\n';
    parsed
  in
  let rec records parsed =
    if !position = length then List.rev parsed
    else begin
      let one = record () in
      match one with
      | Raised _ when !position < length -> fail "data after decoder exception"
      | _ -> records (one :: parsed)
    end
  in
  if
    length < String.length header
    || String.sub stream 0 (String.length header) <> header
  then Error "the stream does not start with the version 1 header"
  else begin
    position := String.length header;
    match records [] with
    | parsed -> Ok parsed
    | exception Violation what -> Error what
  end
