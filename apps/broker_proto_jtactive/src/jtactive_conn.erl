%% @doc One JT/T active-safety attachment connection: read bytes -> frame ->
%% decode -> publish.
%%
%% One process per connection (ranch_protocol). Every complete attachment chunk
%% is published; no reply is sent. The reference attachment server acknowledges
%% uploads and answers file queries, but that is platform business the broker
%% does not pretend to speak (ADR-048). Bad frames are dropped by
%% `jtactive_frame/4' without killing the connection.
-module(jtactive_conn).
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
    case jtactive_frame:push(Buffer, Data, max_frame_bytes(), max_buffer_bytes()) of
        {error, Reason} ->
            logger:warning("jtactive: dropping connection on framing error: ~p",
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
    _ = jtactive_publish:publish(Packet),
    process(Rest, State).

%% Attachments are up to 64 KiB per chunk, so the frame ceiling is larger than
%% the signalling front ends'.
max_frame_bytes() ->
    application:get_env(broker_proto_jtactive, max_frame_bytes, 131072).
max_buffer_bytes() ->
    application:get_env(broker_proto_jtactive, max_buffer_bytes, 262144).
idle_timeout_ms() ->
    application:get_env(broker_proto_jtactive, idle_timeout_ms, 300000).
