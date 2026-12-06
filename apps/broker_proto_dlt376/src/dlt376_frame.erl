%% @doc DL/T 376.1 TCP stream framing: coalesced frames, split frames, noise
%% resynchronisation and bounded buffers.
%%
%% A candidate is accepted only when the checksum passes and the tail byte is
%% `16'. A candidate that fails validation drops one byte and rescans, because
%% a noise run can contain a `68 68' byte pair. A header claiming more than
%% `MaxFrame' bytes fails immediately.
-module(dlt376_frame).
-export([push/3, push/4]).

-spec push(binary(), binary(), pos_integer()) ->
          {[dlt376_codec:packet()], binary()} | {error, term()}.
push(Buffer0, Chunk, Max) ->
    push(Buffer0, Chunk, Max, Max).

-spec push(binary(), binary(), pos_integer(), pos_integer()) ->
          {[dlt376_codec:packet()], binary()} | {error, term()}.
push(Buffer0, Chunk, MaxFrame, MaxBuffer) ->
    Buffer = <<Buffer0/binary, Chunk/binary>>,
    case byte_size(Buffer) > MaxBuffer of
        true -> {error, buffer_too_large};
        false -> drain(Buffer, [], MaxFrame, MaxBuffer)
    end.

drain(Buffer, Acc, MaxFrame, MaxBuffer) ->
    case dlt376_codec:frame_size(Buffer) of
        {ok, Total} when Total > MaxFrame ->
            {error, frame_too_large};
        {ok, Total} when byte_size(Buffer) >= Total ->
            <<Candidate:Total/binary, Rest/binary>> = Buffer,
            case dlt376_codec:decode(Candidate) of
                {ok, Packet, <<>>} -> drain(Rest, [Packet | Acc], MaxFrame, MaxBuffer);
                _ -> resync(Buffer, Acc, MaxFrame, MaxBuffer)
            end;
        {ok, _Total} ->
            {lists:reverse(Acc), Buffer};
        more ->
            {lists:reverse(Acc), Buffer};
        {error, _} ->
            resync(Buffer, Acc, MaxFrame, MaxBuffer)
    end.

resync(<<>>, Acc, _MaxFrame, _MaxBuffer) -> {lists:reverse(Acc), <<>>};
resync(<<_, Rest/binary>>, Acc, MaxFrame, MaxBuffer) ->
    drain(Rest, Acc, MaxFrame, MaxBuffer).