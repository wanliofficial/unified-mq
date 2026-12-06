%% @doc One HJ 212 TCP connection: read bytes -> frame -> publish -> answer.
%%
%% One process per connection (ranch_protocol). Every valid frame is published;
%% a frame whose `Flag' has the A bit (1) also gets a `CN=9014' data answer.
%% Bad-CRC candidates are dropped by `hj212_frame' without killing the
%% connection.
-module(hj212_conn).
-export([start/3]).

-spec start(ranch:ref(), module(), map()) -> ok.
start(Ref, Transport, _Opts) ->
    case ranch:handshake(Ref) of
        {ok, Socket} ->
            loop(#{socket => Socket, transport => Transport,
                   buffer => <<>>,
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
    case hj212_frame:push(Buffer, Data, max_frame_bytes(), max_buffer_bytes()) of
        {error, Reason} ->
            logger:warning("hj212: dropping connection on framing error: ~p",
                           [Reason]),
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

handle_frame(Packet, State) ->
    case hj212_publish:publish(Packet) of
        ok -> ok;
        {error, Reason} ->
            logger:warning("hj212: publish failed: ~p", [Reason])
    end,
    maybe_respond(Packet, State),
    State.

maybe_respond(Packet, State) ->
    case application:get_env(broker_proto_hj212, respond_uplink, true) of
        true ->
            case hj212_codec:response(Packet) of
                {ok, Bin} -> send(Bin, State);
                ignore -> ok
            end;
        false ->
            ok
    end.

send(Bin, #{socket := Socket, transport := Transport}) ->
    _ = Transport:send(Socket, Bin),
    ok.

max_frame_bytes() ->
    application:get_env(broker_proto_hj212, max_frame_bytes, 4096).
max_buffer_bytes() ->
    application:get_env(broker_proto_hj212, max_buffer_bytes, 65536).
idle_timeout_ms() ->
    application:get_env(broker_proto_hj212, idle_timeout_ms, 300000).