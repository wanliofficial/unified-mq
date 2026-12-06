%% @doc DL/T 645-2007 TCP stream framing: coalesced frames, split frames,
%% noise/preamble resynchronisation and bounded buffers.
%%
%% A candidate is accepted only when the checksum passes and the tail byte is
%% `16'. A candidate that fails validation drops one byte and rescans, because
%% a noise run can contain a `68' byte that is not a frame head. Leading `0xFE'
%% preamble bytes are skipped before the first `68'.
-module(dlt645_frame).
-export([push/3, push/4]).

-spec push(binary(), binary(), pos_integer()) ->
          {[dlt645_codec:packet()], binary()} | {error, term()}.
push(Buffer0, Chunk, Max) ->
    push(Buffer0, Chunk, Max, Max).

-spec push(binary(), binary(), pos_integer(), pos_integer()) ->
          {[dlt645_codec:packet()], binary()} | {error, term()}.
push(Buffer0, Chunk, MaxFrame, MaxBuffer) ->
    Buffer = <<Buffer0/binary, Chunk/binary>>,
    case byte_size(Buffer) > MaxBuffer of
        true -> {error, buffer_too_large};
        false -> drain(Buffer, [], MaxFrame, MaxBuffer)
    end.

drain(<<>>, Acc, _MaxFrame, _MaxBuffer) ->
    {lists:reverse(Acc), <<>>};
drain(Buffer, Acc, MaxFrame, MaxBuffer) ->
    case binary:match(Buffer, <<16#68>>) of
        nomatch ->
            {lists:reverse(Acc), <<>>};
        {0, _} ->
            try_frame(Buffer, Acc, MaxFrame, MaxBuffer);
        {Pos, _} ->
            drain(binary:part(Buffer, Pos, byte_size(Buffer) - Pos),
                  Acc, MaxFrame, MaxBuffer)
    end.

try_frame(Buffer, Acc, MaxFrame, MaxBuffer) ->
    case dlt645_codec:frame_size(Buffer) of
        {ok, Total} when Total > MaxFrame ->
            {error, frame_too_large};
        {ok, Total} when byte_size(Buffer) >= Total ->
            <<Candidate:Total/binary, Rest/binary>> = Buffer,
            case dlt645_codec:decode(Candidate) of
                {ok, Packet, <<>>} ->
                    drain(Rest, [Packet | Acc], MaxFrame, MaxBuffer);
                _ ->
                    resync(Buffer, Acc, MaxFrame, MaxBuffer)
            end;
        {ok, _Total} ->
            {lists:reverse(Acc), Buffer};
        more ->
            {lists:reverse(Acc), Buffer};
        {error, _} ->
            resync(Buffer, Acc, MaxFrame, MaxBuffer)
    end.

resync(<<>>, Acc, _MaxFrame, _MaxBuffer) ->
    {lists:reverse(Acc), <<>>};
resync(<<_, Rest/binary>>, Acc, MaxFrame, MaxBuffer) ->
    drain(Rest, Acc, MaxFrame, MaxBuffer).