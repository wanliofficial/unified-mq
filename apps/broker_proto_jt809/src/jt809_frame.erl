%% @doc JT/T 809 TCP stream framing: coalesced frames, noise resynchronisation
%% and a bounded buffer (pure functions).
%%
%% A bare 0x5B only opens a frame and a bare 0x5D only closes one (both are
%% escaped inside the frame), so a candidate is 0x5B ... next 0x5D. A candidate
%% is accepted only when it unescapes, its length matches and its CRC verifies;
%% a bad candidate drops one byte and rescans. An opening 0x5B with no partner
%% within `max_frame_bytes' is dropped so a corrupt delimiter cannot stall the
%% stream, and a read buffer past `max_buffer_bytes' fails outright.
-module(jt809_frame).
-export([push/4, push/5]).

-spec push(binary(), binary(), pos_integer(), pos_integer()) ->
          {[jt809_codec:packet()], binary()} | {error, term()}.
push(Buffer0, Chunk, MaxFrame, MaxBuffer) ->
    push(Buffer0, Chunk, MaxFrame, MaxBuffer, false).

-spec push(binary(), binary(), pos_integer(), pos_integer(), boolean()) ->
          {[jt809_codec:packet()], binary()} | {error, term()}.
push(Buffer0, Chunk, MaxFrame, MaxBuffer, Version2019) ->
    Buffer = <<Buffer0/binary, Chunk/binary>>,
    case byte_size(Buffer) > MaxBuffer of
        true -> {error, buffer_too_large};
        false -> scan(Buffer, MaxFrame, Version2019, [])
    end.

scan(Buffer, MaxFrame, Version2019, Acc) ->
    case binary:match(Buffer, <<16#5B>>) of
        nomatch ->
            {lists:reverse(Acc), keep_tail(Buffer)};
        {Pos, _} ->
            Buf1 = binary:part(Buffer, Pos, byte_size(Buffer) - Pos),
            find_frame(Buf1, MaxFrame, Version2019, Acc)
    end.

find_frame(Buf1, MaxFrame, Version2019, Acc) ->
    case jt809_codec:find_end(Buf1) of
        nomatch ->
            case byte_size(Buf1) > MaxFrame of
                true ->
                    scan(binary:part(Buf1, 1, byte_size(Buf1) - 1),
                         MaxFrame, Version2019, Acc);
                false ->
                    {lists:reverse(Acc), Buf1}
            end;
        {EndRel, _} ->
            End = EndRel + 1,
            <<Candidate:End/binary, Tail/binary>> = Buf1,
            case jt809_codec:check_candidate(Candidate, Version2019) of
                {ok, Packet} ->
                    scan(Tail, MaxFrame, Version2019, [Packet | Acc]);
                {error, _} ->
                    scan(binary:part(Buf1, 1, byte_size(Buf1) - 1),
                         MaxFrame, Version2019, Acc)
            end
    end.

%% Keep a trailing 0x5B so an opening delimiter split across reads survives.
keep_tail(<<>>) -> <<>>;
keep_tail(Buffer) ->
    case binary:last(Buffer) of
        16#5B -> <<16#5B>>;
        _ -> <<>>
    end.
