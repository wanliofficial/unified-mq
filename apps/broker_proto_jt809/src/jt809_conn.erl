%% @doc One JT/T 809 TCP connection: read bytes -> frame -> decode -> publish.
%%
%% One process per connection (ranch_protocol). Every complete frame is
%% published; no reply is sent. A superior/subordinate platform handshake
%% (0x1001 login -> 0x1002) is platform business that the broker does not
%% pretend to speak (ADR-045); this front end only lands the frames. Bad frames
%% are dropped by `jt809_frame/4' without killing the connection.
-module(jt809_conn).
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
    case jt809_frame:push(Buffer, Data, max_frame_bytes(), max_buffer_bytes(),
                          version2019()) of
        {error, Reason} ->
            logger:warning("jt809: dropping connection on framing error: ~p",
                           [Reason]),
            _ = (maps:get(transport, State)):close(maps:get(socket, State)),
            ok;
        {Packets, Rest} ->
            State1 = process(Packets, State#{buffer := Rest,
                                             last := erlang:monotonic_time(millisecond)}),
            loop(State1)
    end.

process([], State) -> State;
process([Packet | Rest], State) ->
    _ = jt809_publish:publish(Packet),
    process(Rest, State).

max_frame_bytes() ->
    application:get_env(broker_proto_jt809, max_frame_bytes, 8192).
max_buffer_bytes() ->
    application:get_env(broker_proto_jt809, max_buffer_bytes, 65536).
idle_timeout_ms() ->
    application:get_env(broker_proto_jt809, idle_timeout_ms, 300000).
version2019() ->
    application:get_env(broker_proto_jt809, version2019, false) =:= true.
