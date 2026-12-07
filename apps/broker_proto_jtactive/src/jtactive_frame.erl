%% @doc JT/T active-safety attachment framing: back-to-back attachment chunks,
%% `30 31 63 64'-based resynchronisation and bounded buffers (pure functions).
%%
%% A chunk is magic + 62-byte header-driven length + body. The framer finds the
%% magic, reads `Length', and only advances when the whole chunk is present. A
%% bogus magic or an implausible length drops one byte and rescans, so garbage
%% cannot stall the stream. Three bytes of tail are kept so a magic split across
%% reads is not lost.
-module(jtactive_frame).
-export([push/3, push/4]).

-define(MAGIC, <<16#30, 16#31, 16#63, 16#64>>).

-spec push(binary(), binary(), pos_integer()) ->
          {[jtactive_codec:packet()], binary()} | {error, term()}.
push(Buffer0, Chunk, MaxFrame) ->
    push(Buffer0, Chunk, MaxFrame, 262144).

-spec push(binary(), binary(), pos_integer(), pos_integer()) ->
          {[jtactive_codec:packet()], binary()} | {error, term()}.
push(Buffer0, Chunk, MaxFrame, MaxBuffer) ->
    Buffer = <<Buffer0/binary, Chunk/binary>>,
    case byte_size(Buffer) > MaxBuffer of
        true -> {error, buffer_too_large};
        false -> scan(Buffer, MaxFrame, [])
    end.

scan(Buffer, MaxFrame, Acc) ->
    case jtactive_codec:find_magic(Buffer) of
        nomatch ->
            {lists:reverse(Acc), keep_tail(Buffer)};
        {Pos, _} ->
            Buf1 = binary:part(Buffer, Pos, byte_size(Buffer) - Pos),
            step(Buf1, MaxFrame, Acc)
    end.

step(Buf1, _MaxFrame, Acc) when byte_size(Buf1) < 62 ->
    {lists:reverse(Acc), Buf1};
step(Buf1, MaxFrame, Acc) ->
    <<_:58/binary, Len:32, _/binary>> = Buf1,
    Total = 62 + Len,
    case Total > MaxFrame of
        true ->
            drop_one(Buf1, MaxFrame, Acc);
        false when byte_size(Buf1) < Total ->
            {lists:reverse(Acc), Buf1};
        false ->
            <<Candidate:Total/binary, Tail/binary>> = Buf1,
            case jtactive_codec:check_candidate(Candidate) of
                {ok, Packet} ->
                    scan(Tail, MaxFrame, [Packet | Acc]);
                {error, _} ->
                    drop_one(Buf1, MaxFrame, Acc)
            end
    end.

drop_one(Buf1, MaxFrame, Acc) ->
    scan(binary:part(Buf1, 1, byte_size(Buf1) - 1), MaxFrame, Acc).

%% Keep the last three bytes so a 4-byte magic split across reads survives.
keep_tail(Buffer) when byte_size(Buffer) =< 3 -> Buffer;
keep_tail(Buffer) ->
    binary:part(Buffer, byte_size(Buffer) - 3, 3).
