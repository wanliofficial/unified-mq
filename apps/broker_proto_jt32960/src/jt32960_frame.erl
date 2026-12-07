%% @doc GB/T 32960 TCP stream framing: coalesced frames, split frames, noise
%% resynchronisation and a bounded buffer (pure functions).
%%
%% A frame is self-delimiting (`##' + 24-byte header carries DataUnitLength), so
%% the framer reads the length instead of scanning for a closing delimiter. A
%% bogus magic or an implausible length drops one byte and rescans for the next
%% `##', so garbage or a corrupt length cannot stall the stream. One byte of
%% tail is kept so a `#' split across reads is not lost.
-module(jt32960_frame).
-export([push/3, push/4]).

-spec push(binary(), binary(), pos_integer()) ->
          {[jt32960_codec:packet()], binary()} | {error, term()}.
push(Buffer0, Chunk, MaxFrame) ->
    push(Buffer0, Chunk, MaxFrame, 65536).

-spec push(binary(), binary(), pos_integer(), pos_integer()) ->
          {[jt32960_codec:packet()], binary()} | {error, term()}.
push(Buffer0, Chunk, MaxFrame, MaxBuffer) ->
    Buffer = <<Buffer0/binary, Chunk/binary>>,
    case byte_size(Buffer) > MaxBuffer of
        true -> {error, buffer_too_large};
        false -> scan(Buffer, MaxFrame, [])
    end.

scan(Buffer, MaxFrame, Acc) ->
    case jt32960_codec:find_magic(Buffer) of
        nomatch ->
            {lists:reverse(Acc), keep_tail(Buffer)};
        {Pos, _} ->
            Buf1 = binary:part(Buffer, Pos, byte_size(Buffer) - Pos),
            step(Buf1, MaxFrame, Acc)
    end.

step(Buf1, _MaxFrame, Acc) when byte_size(Buf1) < 24 ->
    {lists:reverse(Acc), Buf1};
step(Buf1, MaxFrame, Acc) ->
    <<_:22/binary, Len:16, _/binary>> = Buf1,
    Total = 24 + Len + 1,
    case Len > 65531 orelse Total > MaxFrame of
        true ->
            drop_one(Buf1, MaxFrame, Acc);
        false when byte_size(Buf1) < Total ->
            {lists:reverse(Acc), Buf1};
        false ->
            <<Candidate:Total/binary, Tail/binary>> = Buf1,
            case jt32960_codec:check_candidate(Candidate) of
                {ok, Packet} ->
                    scan(Tail, MaxFrame, [Packet | Acc]);
                {error, _} ->
                    drop_one(Buf1, MaxFrame, Acc)
            end
    end.

drop_one(Buf1, MaxFrame, Acc) ->
    scan(binary:part(Buf1, 1, byte_size(Buf1) - 1), MaxFrame, Acc).

%% Keep a trailing '#' so a `##' split across reads survives.
keep_tail(<<>>) -> <<>>;
keep_tail(Buffer) ->
    case binary:last(Buffer) of
        16#23 -> <<16#23>>;
        _ -> <<>>
    end.
