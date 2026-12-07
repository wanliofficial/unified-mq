%% @doc JT/T active-safety attachment frame codec (pure functions, no process,
%% no IO).
%%
%% On the wire (the attachment server, not the JT/T 1078 media stream):
%%
%%   30 31 63 64 | FileName(50 UTF-8, NUL padded) | Offset(4 BE)
%%               | Length(4 BE) | Body(Length)
%%
%% The magic `30 31 63 64' is the same four bytes JT/T 1078 media packets use,
%% but the layout behind it is different (a 50-byte name and two length words
%% instead of a media header), so this front end is its own codec and its own
%% port. There is no delimiter and no checksum: the frame is self-delimiting
%% through `Length'.
%%
%% A file is uploaded in chunks; `Offset' is the byte offset of this chunk in
%% the reassembled file. Landing the chunks is the broker's job, reassembling
%% them is the consumer's.
-module(jtactive_codec).

-export([find_magic/1, check_candidate/1, decode/1, encode/1,
         trim_filename/1]).

-export_type([packet/0]).

-type packet() :: #{file_name := binary(),
                    file_name_trimmed := binary(),
                    offset := non_neg_integer(),
                    length := non_neg_integer(),
                    body := binary(),
                    wire_length := non_neg_integer()}.

-define(MAGIC, <<16#30, 16#31, 16#63, 16#64>>).

%% 4 magic + 50 name + 4 offset + 4 length = 62.
-define(HEADER_BYTES, 62).
-define(MIN_FRAME, ?HEADER_BYTES).

%%%_* Frame boundary ---------------------------------------------------------

-spec find_magic(binary()) -> {non_neg_integer(), 4} | nomatch.
find_magic(Buf) -> binary:match(Buf, ?MAGIC).

%%%_* Candidate --------------------------------------------------------------

%% @doc Validate one complete on-wire frame (magic ... body inclusive).
-spec check_candidate(binary()) -> {ok, packet()} | {error, term()}.
check_candidate(Bin) when byte_size(Bin) >= ?MIN_FRAME ->
    case binary:part(Bin, 0, 4) of
        ?MAGIC -> decode_inner(Bin);
        _ -> {error, bad_header}
    end;
check_candidate(_) -> {error, bad_header}.

%%%_* Decode -----------------------------------------------------------------

-spec decode(binary()) -> {ok, packet(), binary()} | more | {error, term()}.
decode(<<16#30, 16#31, 16#63, 16#64, _/binary>> = Buffer) ->
    case byte_size(Buffer) < ?HEADER_BYTES of
        true -> more;
        false -> decode_header(Buffer)
    end;
decode(_) -> {error, bad_header}.

decode_header(Buffer) ->
    <<_:58/binary, Len:32, _/binary>> = Buffer,
    Total = ?HEADER_BYTES + Len,
    case byte_size(Buffer) >= Total of
        false -> more;
        true ->
            <<Candidate:Total/binary, Rest/binary>> = Buffer,
            case check_candidate(Candidate) of
                {ok, Packet} -> {ok, Packet, Rest};
                {error, _} = E -> E
            end
    end.

decode_inner(Bin) ->
    <<16#30, 16#31, 16#63, 16#64, FileName:50/binary, Offset:32,
      Len:32, Body:Len/binary>> = Bin,
    {ok, #{file_name => FileName,
           file_name_trimmed => trim_filename(FileName),
           offset => Offset,
           length => Len,
           body => Body,
           wire_length => byte_size(Bin)}}.

%%%_* Encode -----------------------------------------------------------------

%% @doc Build one frame. Used by tests and the reference harness; the front end
%% itself only decodes. `file_name' is padded/truncated to 50 bytes.
-spec encode(map()) -> binary().
encode(#{file_name := FileName, offset := Offset, body := Body}) ->
    Padded = pad_filename(FileName),
    Len = byte_size(Body),
    <<?MAGIC/binary, Padded/binary, Offset:32, Len:32, Body/binary>>.

pad_filename(FileName) when byte_size(FileName) >= 50 ->
    binary:part(FileName, 0, 50);
pad_filename(FileName) ->
    Pad = 50 - byte_size(FileName),
    <<FileName/binary, (binary:copy(<<0>>, Pad))/binary>>.

%%%_* Names ------------------------------------------------------------------

%% @doc Drop trailing NUL padding from the 50-byte file-name field.
-spec trim_filename(binary()) -> binary().
trim_filename(FileName) -> trim_filename(FileName, byte_size(FileName)).

trim_filename(_FileName, 0) -> <<>>;
trim_filename(FileName, N) ->
    case binary:last(FileName) of
        0 -> trim_filename(binary:part(FileName, 0, N - 1), N - 1);
        _ -> FileName
    end.
