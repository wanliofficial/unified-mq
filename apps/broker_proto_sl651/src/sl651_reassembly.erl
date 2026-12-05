%% @doc SL651 M3 multipart reassembly (pure functions).
%%
%% Key = {center, station, function}; each packet body is stored by packet
%% number. ETB = keep going; ETX = concatenate in packet order if complete, or
%% return the missing packet numbers so the connection can NAK.
%%
%% The state carries its own limits under the `limits' key so `new/2' stays
%% a pure function without a separate handle.
-module(sl651_reassembly).
-export([new/2, add/2]).
-export_type([state/0]).

-type state() :: map().

-spec new(pos_integer(), pos_integer()) -> state().
new(MaxPackets, MaxBytes) -> #{limits => {MaxPackets, MaxBytes}}.

-spec add(sl651_codec:frame(), state()) ->
          {continue, state()} | {complete, binary(), state()} |
          {missing, [pos_integer()], state()} | {error, term()}.
add(#{packet := #{total := Total, number := Number}, body := Body,
      end_of_text := End, central := C, station := S, function := F}, State0) ->
    {MaxPackets, MaxBytes} = limits(State0),
    case Total > MaxPackets of
        true -> {error, too_many_packets};
        false ->
            Key = {C, S, F},
            Entry0 = maps:get(Key, State0, #{total => Total, packets => #{},
                                             bytes => 0}),
            Packets0 = maps:get(packets, Entry0),
            New = not maps:is_key(Number, Packets0),
            Bytes = maps:get(bytes, Entry0) +
                    case New of true -> byte_size(Body); false -> 0 end,
            case Bytes > MaxBytes of
                true -> {error, too_many_bytes};
                false ->
                    Entry = Entry0#{packets := maps:put(Number, Body, Packets0),
                                    bytes := Bytes},
                    State = maps:put(Key, Entry, State0),
                    case End of
                        etb -> {continue, State};
                        etx -> finish(Key, Entry, State);
                        _ -> {continue, State}
                    end
            end
    end.

finish(Key, #{total := Total, packets := Packets}, State) ->
    Missing = [N || N <- lists:seq(1, Total), not maps:is_key(N, Packets)],
    case Missing of
        [] ->
            Body = iolist_to_binary([maps:get(N, Packets)
                                     || N <- lists:seq(1, Total)]),
            {complete, Body, maps:remove(Key, State)};
        _ -> {missing, Missing, State}
    end.

limits(#{limits := Limits}) -> Limits;
limits(_) -> {4096, 1048576}.