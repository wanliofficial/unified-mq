%% @doc JT/T 808 TCP stream framing: coalesced frames, split frames, noise
%% resynchronisation and a bounded buffer (pure functions).
%%
%% A bare 0x7E only appears at a frame boundary (0x7E inside the body is
%% escaped), so a candidate is 0x7E ... next 0x7E. A candidate is accepted only
%% when it unescapes, its XOR verifies and its length matches; a bad candidate
%% drops one byte and rescans. A stray 0x7E with no partner within
%% `max_frame_bytes' is dropped so a corrupt opening delimiter cannot stall the
%% stream, and a read buffer past `max_buffer_bytes' fails outright.
-module(jt808_frame).
-export([push/3, push/4]).

-spec push(binary(), binary(), pos_integer()) ->
          {[jt808_codec:packet()], binary()} | {error, term()}.
push(Buffer0, Chunk, MaxFrame) ->
    push(Buffer0, Chunk, MaxFrame, 65536).

-spec push(binary(), binary(), pos_integer(), pos_integer()) ->
          {[jt808_codec:packet()], binary()} | {error, term()}.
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
    case jt808_codec:find_close(Buf1) of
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
            case jt808_codec:check_candidate(Candidate) of
                {ok, Packet} ->
                    scan(Tail, MaxFrame, [Packet | Acc]);
                {error, _} ->
                    scan(binary:part(Buf1, 1, byte_size(Buf1) - 1),
                         MaxFrame, Acc)
            end
    end.