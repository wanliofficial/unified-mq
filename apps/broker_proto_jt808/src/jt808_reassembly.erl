%% @doc JT/T 808 split-packet reassembly (pure functions).
%%
%% A message whose BodyAttr split bit is set is carried across several JT/T
%% frames, each with the same {phone, msg_id, seq} and a package item
%% {pkg_total, pkg_seq}. Each packet body is stored by pkg_seq; when all pieces
%% are present the bodies are concatenated in pkg_seq order into a single
%% logical packet (split bit cleared, pkg fields dropped, `reassembled => true').
%%
%% Non-split packets pass straight through as `{complete, Packet, State}' so the
%% connection can treat every message uniformly.
%%
%% State carries its own limits under the `limits' key so `new/2' stays a pure
%% function without a separate handle.
-module(jt808_reassembly).
-export([new/2, add/2]).
-export_type([state/0]).

-type state() :: map().

-spec new(pos_integer(), pos_integer()) -> state().
new(MaxPieces, MaxBytes) -> #{limits => {MaxPieces, MaxBytes}}.

-spec add(jt808_codec:packet(), state()) ->
          {continue, state()} | {complete, jt808_codec:packet(), state()} |
          {error, term()}.
add(#{has_pkg := false} = Packet, State) ->
    {complete, Packet, State};
add(#{has_pkg := true, phone := Phone, msg_id := MsgId, seq := Seq,
      pkg_total := Total, pkg_seq := Index, body := Body,
      version2019 := V, body_attr := Attr, rsa := Rsa} = _Packet, State0) ->
    {MaxPieces, MaxBytes} = limits(State0),
    case Total > MaxPieces of
        true -> {error, too_many_pieces};
        false ->
            case Index >= 1 andalso Index =< Total of
                false -> {error, bad_piece_index};
                true ->
                    Key = {Phone, MsgId, Seq},
                    Entry0 = maps:get(Key, State0,
                                      #{total => Total, pieces => #{},
                                        bytes => 0}),
                    Pieces0 = maps:get(pieces, Entry0),
                    New = not maps:is_key(Index, Pieces0),
                    Bytes = maps:get(bytes, Entry0) +
                            case New of true -> byte_size(Body); false -> 0 end,
                    case Bytes > MaxBytes of
                        true -> {error, too_many_bytes};
                        false ->
                            Entry = Entry0#{pieces := maps:put(Index, Body, Pieces0),
                                            bytes := Bytes},
                            State = maps:put(Key, Entry, State0),
                            finish(Key, Total, V, Attr, Rsa, Phone, MsgId, Seq,
                                   Entry, State)
                    end
            end
    end.

finish(Key, Total, V, Attr, Rsa, Phone, MsgId, Seq,
       #{pieces := Pieces}, State) ->
    Missing = [N || N <- lists:seq(1, Total), not maps:is_key(N, Pieces)],
    case Missing of
        [] ->
            Body = iolist_to_binary([maps:get(N, Pieces)
                                     || N <- lists:seq(1, Total)]),
            Packet = #{version2019 => V,
                       msg_id => MsgId,
                       body_attr => clear_split(Attr),
                       phone => Phone,
                       seq => Seq,
                       rsa => Rsa,
                       has_pkg => false,
                       body => Body,
                       body_len => byte_size(Body),
                       checksum => undefined,
                       reassembled => true,
                       pkg_pieces => Total},
            {complete, Packet, maps:remove(Key, State)};
        _ ->
            {continue, State}
    end.

%% Clear the split bit (0x20) in the high attribute byte.
clear_split(<<Hi:8, Lo:8>>) -> <<(Hi band 16#DF):8, Lo:8>>.

limits(#{limits := Limits}) -> Limits;
limits(_) -> {512, 1048576}.