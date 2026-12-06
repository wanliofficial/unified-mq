%% @doc One JT/T 808 TCP connection: read bytes -> frame -> decode ->
%% reassemble -> publish.
%%
%% One process per connection (ranch_protocol). Every complete logical message
%% (a plain frame, or a fully reassembled split message) is published. No reply
%% is sent: this front end only forwards positioning and messages for landing
%% (ADR-043 D5); any platform-side acknowledgement is out of scope. Bad frames
%% are dropped by `jt808_frame' without killing the connection.
-module(jt808_conn).
-export([start/3]).

-spec start(ranch:ref(), module(), map()) -> ok.
start(Ref, Transport, _Opts) ->
    case ranch:handshake(Ref) of
        {ok, Socket} ->
            loop(#{socket => Socket, transport => Transport,
                   buffer => <<>>,
                   reassembly => jt808_reassembly:new(max_pieces(), max_bytes()),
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
    case jt808_frame:push(Buffer, Data, max_frame_bytes(), max_buffer_bytes()) of
        {error, Reason} ->
            logger:warning("jt808: dropping connection on framing error: ~p",
                           [Reason]),
            _ = (maps:get(transport, State)):close(maps:get(socket, State)),
            ok;
        {Frames, Rest} ->
            State1 = process(Frames, State#{buffer := Rest,
                                            last := erlang:monotonic_time(millisecond)}),
            loop(State1)
    end.

process([], State) -> State;
process([Packet | Rest], State0) ->
    State = handle_packet(Packet, State0),
    process(Rest, State).

handle_packet(Packet, State0) ->
    #{reassembly := Reassembly} = State0,
    case jt808_reassembly:add(Packet, Reassembly) of
        {complete, Logical, R} ->
            _ = jt808_publish:publish(Logical),
            State0#{reassembly := R};
        {continue, R} ->
            State0#{reassembly := R};
        {error, Reason} ->
            logger:warning("jt808: reassembly error: ~p", [Reason]),
            State0#{reassembly := jt808_reassembly:new(max_pieces(), max_bytes())}
    end.

max_frame_bytes() ->
    application:get_env(broker_proto_jt808, max_frame_bytes, 8192).
max_buffer_bytes() ->
    application:get_env(broker_proto_jt808, max_buffer_bytes, 65536).
max_pieces() ->
    application:get_env(broker_proto_jt808, max_reassembly_pieces, 512).
max_bytes() ->
    application:get_env(broker_proto_jt808, max_reassembly_bytes, 1048576).
idle_timeout_ms() ->
    application:get_env(broker_proto_jt808, idle_timeout_ms, 300000).