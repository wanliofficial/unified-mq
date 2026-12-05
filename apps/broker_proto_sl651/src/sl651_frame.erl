%% @doc SL651 TCP stream framing: coalesced frames, split frames, noise
%% resynchronisation and bounded buffers.
%%
%% A candidate is accepted only when the whole-frame CRC passes. A candidate
%% with a bad CRC drops one byte and rescans, because a noise run can contain
%% 7E 7E. A header claiming more than `Max' bytes fails immediately.
-module(sl651_frame).
-export([push/3]).

-spec push(binary(), binary(), pos_integer()) ->
          {[sl651_codec:frame()], binary()} | {error, term()}.
push(Buffer0, Chunk, Max) ->
    Buffer = <<Buffer0/binary, Chunk/binary>>,
    case byte_size(Buffer) > Max of
        true -> {error, buffer_too_large};
        false -> drain(Buffer, [], Max)
    end.

drain(Buffer, Acc, Max) ->
    case sl651_codec:frame_size(Buffer) of
        {ok, _Mode, Total} when Total > Max ->
            {error, frame_too_large};
        {ok, _Mode, Total} when byte_size(Buffer) >= Total ->
            <<Candidate:Total/binary, Rest/binary>> = Buffer,
            case sl651_codec:decode(Candidate) of
                {ok, Frame, <<>>} -> drain(Rest, [Frame | Acc], Max);
                {error, _} -> resync(Buffer, Acc, Max)
            end;
        {ok, _Mode, _Total} -> {lists:reverse(Acc), Buffer};
        more -> {lists:reverse(Acc), Buffer};
        {error, _} -> resync(Buffer, Acc, Max)
    end.

resync(<<>>, Acc, _Max) -> {lists:reverse(Acc), <<>>};
resync(<<_, Rest/binary>>, Acc, Max) -> drain(Rest, Acc, Max).