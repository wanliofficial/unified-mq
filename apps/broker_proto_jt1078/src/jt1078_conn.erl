%% @doc One JT/T 1078 media connection: read bytes -> frame -> parse -> aggregate
%% -> publish.
%%
%% One process per connection (ranch_protocol). The terminal connects to the
%% media port after the platform sends 0x9101 and then streams continuously; the
%% first packet's 30 31 63 64 magic identifies it. Each complete media frame is
%% aggregated and published as one opaque blob. No reply is sent. On close or
%% idle timeout any half-frame is flushed before the socket closes.
-module(jt1078_conn).
-export([start/3]).

-spec start(ranch:ref(), module(), map()) -> ok.
start(Ref, Transport, _Opts) ->
    case ranch:handshake(Ref) of
        {ok, Socket} ->
            loop(#{socket => Socket, transport => Transport,
                   buffer => <<>>,
                   aggregate => jt1078_aggregate:new(max_stream_bytes(),
                                                     max_streams()),
                   last => erlang:monotonic_time(millisecond)});
        {continue, _} ->
            _ = ranch:handshake_cancel(Ref),
            ok
    end.

loop(State) ->
    #{socket := Socket, transport := Transport, last := Last} = State,
    Timeout = idle_timeout_ms() - (erlang:monotonic_time(millisecond) - Last),
    case Timeout =< 0 of
        true -> shutdown(State);
        false ->
            ok = Transport:setopts(Socket, [{active, once}]),
            receive
                {tcp, Socket, Data} -> handle_data(Data, State);
                {ssl, Socket, Data} -> handle_data(Data, State);
                {tcp_closed, Socket} -> shutdown(State);
                {ssl_closed, Socket} -> shutdown(State);
                {tcp_error, Socket, _} -> shutdown(State);
                {ssl_error, Socket, _} -> shutdown(State);
                _Other -> loop(State)
            after Timeout -> shutdown(State)
            end
    end.

handle_data(Data, #{buffer := Buffer} = State) ->
    case jt1078_frame:push(Buffer, Data, max_packet_bytes(), max_buffer_bytes(),
                           sim_bytes()) of
        {error, Reason} ->
            logger:warning("jt1078: dropping connection on framing error: ~p",
                           [Reason]),
            shutdown(State);
        {Packets, Rest} ->
            State1 = process(Packets,
                             State#{buffer := Rest,
                                    last := erlang:monotonic_time(millisecond)}),
            loop(State1)
    end.

process([], State) -> State;
process([Packet | Rest], State0) ->
    process(Rest, handle_packet(Packet, State0)).

handle_packet(Packet, State0) ->
    #{aggregate := Aggregate} = State0,
    case jt1078_aggregate:add(Packet, Aggregate) of
        {continue, Aggregate1} ->
            State0#{aggregate := Aggregate1};
        {emit, Blob, Aggregate1} ->
            _ = jt1078_publish:publish(Blob),
            State0#{aggregate := Aggregate1};
        {error, Reason} ->
            logger:warning("jt1078: aggregation error: ~p", [Reason]),
            State0
    end.

%% Flush any half-frame, then close the socket.
shutdown(State) ->
    #{aggregate := Aggregate, socket := Socket, transport := Transport} = State,
    {Blobs, _} = jt1078_aggregate:flush(Aggregate),
    lists:foreach(fun(Blob) -> _ = jt1078_publish:publish(Blob) end, Blobs),
    _ = Transport:close(Socket),
    ok.

sim_bytes() -> application:get_env(broker_proto_jt1078, sim_bytes, 6).
max_packet_bytes() ->
    application:get_env(broker_proto_jt1078, max_packet_bytes, 2048).
max_buffer_bytes() ->
    application:get_env(broker_proto_jt1078, max_buffer_bytes, 65536).
max_stream_bytes() ->
    application:get_env(broker_proto_jt1078, max_stream_bytes, 4194304).
max_streams() ->
    application:get_env(broker_proto_jt1078, max_streams, 64).
idle_timeout_ms() ->
    application:get_env(broker_proto_jt1078, idle_timeout_ms, 300000).