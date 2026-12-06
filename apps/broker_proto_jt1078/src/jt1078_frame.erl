%% @doc JT/T 1078 media-stream framing: back-to-back media packets,
%% `30 31 63 64'-based resynchronisation and bounded buffers (pure functions).
%%
%% Media packets carry no delimiter and no checksum: a packet is
%% `30 31 63 64` + fixed header + length word + body. The framer finds the
%% magic, reads the header-driven length word, and only advances when the whole
%% packet is present. A bogus magic or an implausible length drops one byte and
%% rescans for the next magic, so garbage or a corrupt length cannot stall the
%% stream. Leading noise is discarded; a 3-byte tail is kept so a magic split
%% across reads is not lost.
-module(jt1078_frame).
-export([push/4, push/5]).

-define(MAGIC, <<16#30,16#31,16#63,16#64>>).

-spec push(binary(), binary(), pos_integer(), pos_integer()) ->
          {[jt1078_codec:packet()], binary()} | {error, term()}.
push(Buffer0, Chunk, MaxPacket, MaxBuffer) ->
    push(Buffer0, Chunk, MaxPacket, MaxBuffer, 6).

-spec push(binary(), binary(), pos_integer(), pos_integer(), pos_integer()) ->
          {[jt1078_codec:packet()], binary()} | {error, term()}.
push(Buffer0, Chunk, MaxPacket, MaxBuffer, SimBytes) ->
    Buffer = <<Buffer0/binary, Chunk/binary>>,
    case byte_size(Buffer) > MaxBuffer of
        true -> {error, buffer_too_large};
        false -> scan(Buffer, MaxPacket, SimBytes, [])
    end.

scan(Buffer, MaxPacket, SimBytes, Acc) ->
    case binary:match(Buffer, ?MAGIC) of
        nomatch ->
            {lists:reverse(Acc), keep_tail(Buffer)};
        {Pos, _} ->
            Buf1 = binary:part(Buffer, Pos, byte_size(Buffer) - Pos),
            scan_at(Buf1, MaxPacket, SimBytes, Acc)
    end.

scan_at(Buf1, MaxPacket, SimBytes, Acc) ->
    case jt1078_codec:packet_length(Buf1, SimBytes) of
        more ->
            {lists:reverse(Acc), Buf1};
        {error, _} ->
            resync(Buf1, MaxPacket, SimBytes, Acc);
        {ok, Total} when Total > MaxPacket ->
            resync(Buf1, MaxPacket, SimBytes, Acc);
        {ok, Total} ->
            case byte_size(Buf1) >= Total of
                false ->
                    {lists:reverse(Acc), Buf1};
                true ->
                    <<Cand:Total/binary, Tail/binary>> = Buf1,
                    case jt1078_codec:decode(Cand, SimBytes) of
                        {ok, Packet, <<>>} ->
                            scan(Tail, MaxPacket, SimBytes, [Packet | Acc]);
                        _ ->
                            resync(Buf1, MaxPacket, SimBytes, Acc)
                    end
            end
    end.

%% Drop one byte (the leading 0x30) and look for the next magic.
resync(Buf1, MaxPacket, SimBytes, Acc) when byte_size(Buf1) > 1 ->
    Rest = binary:part(Buf1, 1, byte_size(Buf1) - 1),
    scan(Rest, MaxPacket, SimBytes, Acc);
resync(_Buf1, _MaxPacket, _SimBytes, Acc) ->
    {lists:reverse(Acc), <<>>}.

%% Keep the last (magic length - 1) bytes so a magic split across reads survives.
keep_tail(Buffer) when byte_size(Buffer) =< 3 ->
    Buffer;
keep_tail(Buffer) ->
    binary:part(Buffer, byte_size(Buffer) - 3, 3).