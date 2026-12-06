%% @doc One DL/T 645-2007 TCP connection: read bytes -> frame -> publish.
%%
%% One process per connection (ranch_protocol). Every valid frame is published.
%% No response is sent (ADR-042 D4): this front-end is uplink-landing only, so
%% it neither answers master requests nor acknowledges meter responses. Bad
%% frames are dropped by `dlt645_frame' without killing the connection.
-module(dlt645_conn).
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
    case dlt645_frame:push(Buffer, Data, max_frame_bytes(), max_buffer_bytes()) of
        {error, Reason} ->
            logger:warning("dlt645: dropping connection on framing error: ~p",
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
    case dlt645_publish:publish(Frame) of
        ok -> ok;
        {error, Reason} -> logger:warning("dlt645: publish failed: ~p", [Reason])
    end,
    process(Rest, State0).

max_frame_bytes() ->
    application:get_env(broker_proto_dlt645, max_frame_bytes, 267).
max_buffer_bytes() ->
    application:get_env(broker_proto_dlt645, max_buffer_bytes, 65536).
idle_timeout_ms() ->
    application:get_env(broker_proto_dlt645, idle_timeout_ms, 300000).