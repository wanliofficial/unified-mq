%% @doc JT/T 905 TCP stream framing: coalesced frames, split frames, noise
%% resynchronisation and a bounded buffer (pure functions). Same 7E-discipline
%% as JT/T 808: a bare 0x7E only appears at a frame boundary.
-module(jt905_frame).
-export([push/3, push/4]).

-spec push(binary(), binary(), pos_integer()) ->
          {[jt905_codec:packet()], binary()} | {error, term()}.
push(Buffer0, Chunk, MaxFrame) ->
    push(Buffer0, Chunk, MaxFrame, 65536).

-spec push(binary(), binary(), pos_integer(), pos_integer()) ->
          {[jt905_codec:packet()], binary()} | {error, term()}.
push(Buffer0, Chunk, MaxFrame, MaxBuffer) ->
    Buffer = <<Buffer0/binary, Chunk/binary>>,
    case byte_size(Buffer) > MaxBuffer of
        true -> {error, buffer_too_large};
        false -> scan(Buffer, MaxFrame, [])
    end.

scan(Buffer, MaxFrame, Acc) ->
    case binary:match(Buffer, <<16#7E>>) of
        nomatch ->
            {lists:reverse(Acc), <<>>};
        {Pos, _} ->
            Buf1 = binary:part(Buffer, Pos, byte_size(Buffer) - Pos),
            find_frame(Buf1, MaxFrame, Acc)
    end.

find_frame(Buf1, MaxFrame, Acc) ->
    case jt905_codec:find_close(Buf1) of
        nomatch ->
            case byte_size(Buf1) > MaxFrame of
                true ->
                    scan(binary:part(Buf1, 1, byte_size(Buf1) - 1),
                         MaxFrame, Acc);
                false ->
                    {lists:reverse(Acc), Buf1}
            end;
        {EndRel, _} ->
            End = EndRel + 1,
            <<Candidate:End/binary, Tail/binary>> = Buf1,
            case jt905_codec:check_candidate(Candidate) of
                {ok, Packet} ->
                    scan(Tail, MaxFrame, [Packet | Acc]);
                {error, _} ->
                    scan(binary:part(Buf1, 1, byte_size(Buf1) - 1),
                         MaxFrame, Acc)
            end
    end.
