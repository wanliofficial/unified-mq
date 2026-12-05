%% @doc One SL651 TCP connection: read bytes -> frame -> reassemble ->
%% publish -> confirm.
%%
%% One process per connection (ranch_protocol). Only uplink reports publish;
%% downlink reports are logged, not published. Confirm rules: ETB -> ACK;
%% complete ETX -> EOT (when confirm_uplink); M3 missing packets -> NAK with
%% the first missing packet number in the body.
-module(sl651_conn).
-export([start/3]).

-spec start(ranch:ref(), module(), map()) -> ok.
start(Ref, Transport, _Opts) ->
    case ranch:handshake(Ref) of
        {ok, Socket} ->
            loop(#{socket => Socket, transport => Transport,
                   buffer => <<>>,
                   reassembly => sl651_reassembly:new(max_packets(), max_bytes()),
                   last => erlang:monotonic_time(millisecond)});
        {continue, _} ->
            _ = ranch:handshake_cancel(Ref),
            ok
    end.

loop(State) ->
    #{socket := Socket, transport := Transport, last := Last} = State,
    Timeout = idle_timeout_ms() - (erlang:monotonic_time(millisecond) - Last),
    case Timeout =< 0 of
        true -> _ = Transport:close(Socket), ok;
        false ->
            ok = Transport:setopts(Socket, [{active, once}]),
            receive
                {tcp, Socket, Data} -> handle_data(Data, State);
                {ssl, Socket, Data} -> handle_data(Data, State);
                {tcp_closed, Socket} -> ok;
                {ssl_closed, Socket} -> ok;
                {tcp_error, Socket, _} -> ok;
                {ssl_error, Socket, _} -> ok;
                _Other -> loop(State)
            after Timeout -> _ = Transport:close(Socket), ok
            end
    end.

handle_data(Data, #{buffer := Buffer} = State) ->
    case sl651_frame:push(Buffer, Data, max_frame_bytes()) of
        {error, Reason} ->
            logger:warning("sl651: dropping connection on framing error: ~p", [Reason]),
            _ = (maps:get(transport, State)):close(maps:get(socket, State)),
            ok;
        {Frames, Rest} ->
            State1 = process(Frames, State#{buffer := Rest,
                                            last := erlang:monotonic_time(millisecond)}),
            loop(State1)
    end.

process([], State) -> State;
process([Frame | Rest], State0) ->
    State = handle_frame(Frame, State0),
    process(Rest, State).

handle_frame(#{direction := down}, State) ->
    State;
handle_frame(#{direction := up, end_of_text := etb} = Frame, State0) ->
    State = add(Frame, State0),
    send(Frame, ack, State),
    State;
handle_frame(#{direction := up, end_of_text := etx} = Frame, State0) ->
    case maps:get(transmission, Frame) of
        m1_m2_m4 ->
            _ = sl651_publish:publish(Frame),
            maybe_confirm(Frame, eot, State0),
            State0;
        m3 ->
            #{reassembly := Reassembly} = State0,
            case sl651_reassembly:add(Frame, Reassembly) of
                {complete, Body, R} ->
                    _ = sl651_publish:publish(Frame#{body := Body}),
                    State1 = State0#{reassembly := R},
                    maybe_confirm(Frame, eot, State1),
                    State1;
                {missing, [_ | _], R} ->
                    State1 = State0#{reassembly := R},
                    send(Frame, nak, State1),
                    State1;
                {continue, R} ->
                    State0#{reassembly := R};
                {error, Reason} ->
                    logger:warning("sl651: reassembly error: ~p", [Reason]),
                    State0#{reassembly := sl651_reassembly:new(max_packets(), max_bytes())}
            end
    end;
handle_frame(_Frame, State) ->
    State.

add(Frame, #{reassembly := Reassembly} = State) ->
    case sl651_reassembly:add(Frame, Reassembly) of
        {continue, R} -> State#{reassembly := R};
        {complete, _Body, R} -> State#{reassembly := R};
        {missing, _Missing, R} -> State#{reassembly := R};
        {error, Reason} ->
            logger:warning("sl651: reassembly error: ~p", [Reason]),
            State#{reassembly := sl651_reassembly:new(max_packets(), max_bytes())}
    end.

maybe_confirm(Frame, EndSym, State) ->
    case application:get_env(broker_proto_sl651, confirm_uplink, true) of
        true -> send(Frame, EndSym, State);
        false -> ok
    end.

send(Frame, EndSym, #{socket := Socket, transport := Transport}) ->
    _ = Transport:send(Socket, sl651_codec:confirm(Frame, EndSym)),
    ok.

max_frame_bytes() ->
    application:get_env(broker_proto_sl651, max_frame_bytes, 65535).
max_packets() ->
    application:get_env(broker_proto_sl651, max_multipart_packets, 4096).
max_bytes() ->
    application:get_env(broker_proto_sl651, max_multipart_bytes, 1048576).
idle_timeout_ms() ->
    application:get_env(broker_proto_sl651, idle_timeout_ms, 300000).