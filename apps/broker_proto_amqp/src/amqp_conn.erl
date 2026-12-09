%% @doc AMQP 0-9-1 connection (S5, README §11.1).
%%
%% Implements the subset real clients need for exchange/queue/binding +
%% publish/consume/ack. Messages still travel the broker's normal path:
%% `broker_router' -> `broker_queue' (fsync) -> `broker_subscription'.
%% A queue maps to the destination `amqp/<queue>'; consumers of one queue
%% share a `shared' subscription so AMQP competing-consumer semantics hold.
%%
%% Scope (documented in `docs/protocol-compatibility.md' §4.7, updated by the
%% compatibility remediation pass):
%%   * connection/channel handshake, exchange.declare/delete,
%%     queue.declare/bind/unbind/purge/delete, basic.qos/consume/cancel,
%%     basic.publish, basic.deliver, basic.get, basic.ack/nack/reject,
%%     basic.recover, confirm.select with confirm ack/nack;
%%   * `mandatory' publishes get `basic.return' (312 NO_ROUTE);
%%     `immediate' is refused with 540, never silently ignored;
%%   * tx.select/commit/rollback buffer channel publishes and delivery
%%     acknowledgements until commit; rollback discards both;
%%   * basic properties round-trip through `proto_meta' (`amqp_props');
%%   * redelivered=1 on every delivery that was released unacked before;
%%   * an unknown method is 540 (channel) / 503 (connection), never silence;
%%   * unparseable frames close the connection with 503;
%%   * exchanges: direct, fanout, topic (headers declared but not routed);
%%   * topology is transient (ETS), message bodies are durable.
-module(amqp_conn).

-behaviour(gen_server).

-export([start_link/3]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2,
         code_change/3]).
-ifdef(TEST).
-export([purge_with_generation_for_test/3, get_with_generation_for_test/4]).
-endif.

-include_lib("broker_core/include/broker_message.hrl").
-include_lib("broker_router/include/broker_router.hrl").

-define(FRAME_METHOD, 1).
-define(FRAME_HEADER, 2).
-define(FRAME_BODY, 3).
-define(FRAME_HEARTBEAT, 8).
-define(FRAME_MAX, 131072).
-define(PAYLOAD_MAX, (?FRAME_MAX - 8)).
-define(DEFAULT_TICK, 100).
%% §4.2.7: a zero means the peer does not support heartbeating; otherwise the
%% lower of the two proposed values is used.
-define(DEFAULT_HEARTBEAT, 60).

-record(ch, {
    pending = undefined :: undefined | {binary(), binary(), 0 | 1,
                                        non_neg_integer(), binary()},
    pending_props = #{} :: map(),
    headers = #{} :: map(),
    deliveries = #{} :: map(),
    next_tag = 1 :: pos_integer(),
    prefetch = 0 :: non_neg_integer(),
    consumers = #{} :: map(),
    %% confirm.select: every publish gets a confirm ack/nack with a
    %% monotonically increasing delivery tag (RQ-07).
    confirm = false :: boolean(),
    confirm_seq = 0 :: non_neg_integer(),
    tx = false :: boolean(),
    tx_publishes = [] :: [{binary(), binary(), 0 | 1, binary(), map(), map()}],
    tx_acks = [] :: [{non_neg_integer(), ack | release, term(),
                      non_neg_integer(), non_neg_integer(), non_neg_integer()}]
}).

-record(st, {
    ref :: term(),
    transport :: module() | undefined,
    socket :: term() | undefined,
    buffer = <<>> :: binary(),
    phase = start :: start | tune | open | ready,
    client_id :: binary() | undefined,
    publisher = undefined :: term(),
    no_local_excluded = #{} :: #{{non_neg_integer(), term(), non_neg_integer(), binary()} => map()},
    tenant = <<"t0">> :: binary(),
    vhost = <<"/">> :: binary(),
    principal = undefined :: binary() | undefined,
    frame_max = ?FRAME_MAX :: pos_integer(),
    channels = #{} :: #{non_neg_integer() => #ch{}},
    tick :: reference() | undefined,
    %% §4.2.7 heartbeat negotiation, in milliseconds. Zero disables the
    %% watchdog only when both peers propose zero. `hb_ref' is the watchdog
    %% timer and `hb_misses' counts consecutive ticks with no inbound traffic:
    %% two of them (2*Hb of silence) means the peer is dead and the connection
    %% closes. The pull `tick' above is a different thing (the poll interval)
    %% and must not be reused for this.
    heartbeat = 0 :: non_neg_integer(),
    hb_ref :: reference() | undefined,
    hb_misses = 0 :: non_neg_integer(),
    %% {Partition, Offset} this connection released unacked (nack requeue,
    %% recover, consumer drop). The next delivery of the same position is
    %% redelivered=1 (RQ-11). Connection-local by design: a consumer on
    %% another connection cannot see it yet.
    redelivered = #{} :: #{non_neg_integer() => true},
    deleted_refs = #{} :: #{binary() => non_neg_integer()},
    %% S12-B (ADR-032 D7): whether this connection holds a row in
    %% `connections_current'. Metrics may be off, in which case nothing was
    %% added and `connection_closed/1' must not subtract.
    counted = false :: boolean(),
    %% S12-B: node-level admission lease, taken once the AMQP protocol header
    %% proves the peer speaks 0-9-1 (before that there is no frame we may send),
    %% released in `terminate/2'.
    admission = undefined :: undefined | broker_admission:lease()
}).

%%%_* Lifecycle ------------------------------------------------------------

start_link(Ref, Transport, Opts) ->
    gen_server:start_link(?MODULE, {Ref, Transport, Opts}, []).

init({Ref, Transport, _Opts}) ->
    {ok, #st{ref = Ref, transport = Transport,
             counted = broker_metrics:connection_opened()}}.

terminate(_Reason, #st{counted = Counted} = St) ->
    ok = broker_metrics:connection_closed(Counted),
    ok = broker_admission:release(St#st.admission),
    cleanup(St),
    ok.

%%%_* gen_server -----------------------------------------------------------

handle_call(_Req, _From, St) ->
    {reply, {error, unsupported}, St}.

handle_cast(_Msg, St) ->
    {noreply, St}.

handle_info({handshake, _Ref, Transport, Socket, _Timeout}, #st{phase = start} = St) ->
    %% Do not send connection.start yet: the client sends the 8-byte protocol
    %% header (`AMQP 0 0 9 1') first, and the spec has the server answer start
    %% after seeing it. `parse/2' recognises the header and calls send_start/1.
    St1 = St#st{transport = Transport, socket = Socket},
    rearm(St1);
handle_info({tcp, Socket, Data}, #st{socket = Socket} = St) ->
    on_data(Data, St);
handle_info({ssl, Socket, Data}, #st{socket = Socket} = St) ->
    on_data(Data, St);
handle_info({tcp_closed, Socket}, #st{socket = Socket} = St) ->
    {stop, normal, St};
handle_info({ssl_closed, Socket}, #st{socket = Socket} = St) ->
    {stop, normal, St};
handle_info({tcp_error, Socket, Reason}, #st{socket = Socket} = St) ->
    {stop, {socket_error, Reason}, St};
handle_info({ssl_error, Socket, Reason}, #st{socket = Socket} = St) ->
    {stop, {socket_error, Reason}, St};
handle_info({broker_deliver, ClientId, _MaxQoS, _Refs, {_P, _O, _Msg}},
            #st{client_id = ClientId} = St) ->
    {noreply, arm_tick(pull_all(St))};
handle_info(pull_tick, St) ->
    {noreply, arm_tick(pull_all(St#st{tick = undefined}))};
handle_info(heartbeat_tick, St) ->
    hb_tick(St);
handle_info({amqp_queue_deleted, Channel, Tag, Registration}, St) ->
    case maps:find(Channel, St#st.channels) of
        {ok, Ch} ->
            case maps:find(Tag, Ch#ch.consumers) of
                {ok, #{generation := Generation, queue := Queue,
                       registration := Registration}} ->
                    Ch1 = Ch#ch{consumers = maps:remove(Tag, Ch#ch.consumers)},
                    Args = <<(amqp_codec:encode_shortstr(Tag))/binary, 0:8>>,
                    St0 = clear_no_local(Channel, Tag, St),
                    St1 = St0#st{channels = (St0#st.channels)#{Channel => Ch1},
                                deleted_refs = (St#st.deleted_refs)#{Queue => Generation}},
                    {noreply, send_method(Channel, 60, 30, Args, St1)};
                error ->
                    {noreply, St}
            end;
        error ->
            {noreply, St}
    end;
handle_info(broker_revocation_evict, St) ->
    %% MQ-17 #10: the revoked principal names this session. Close it with the
    %% same auth-failure path a refused login uses.
    connection_error(403, <<"ACCESS_REFUSED - session revoked.">>, 0, 0, St);
handle_info(_Other, St) ->
    {noreply, St}.

code_change(_OldVsn, St, _Extra) -> {ok, St}.

%%%_* Input ----------------------------------------------------------------

on_data(Data, St) ->
    Result = parse(<<(St#st.buffer)/binary, Data/binary>>, St#st{buffer = <<>>}),
    case Result of
        %% Any inbound bytes prove the peer is alive: restart the heartbeat
        %% watchdog (§4.2.7). A heartbeat frame we receive counts too -- that is
        %% exactly what keeps two peers that are otherwise idle from timing out.
        {noreply, St1} -> rearm(arm_heartbeat(St1));
        Other -> Other
    end.

rearm(St) ->
    case set_active(St) of
        ok -> {noreply, St};
        {error, Reason} -> {stop, {socket_error, Reason}, St}
    end.

parse(<<"AMQP", 0, 0, 9, 1, Rest/binary>>, #st{phase = start} = St) ->
    %% S12-B (ADR-032 D7): the protocol header is the first moment the peer's
    %% version is known, and therefore the first moment a refusal frame is legal
    %% -- connection.close with a 0-9-1 reply code the client can parse.
    case admit(St) of
        {ok, St0} ->
            %% Protocol header: answer with connection.start and move on.
            {noreply, St1} = send_start(St0),
            parse(Rest, St1);
        {error, St0} ->
            refuse_full(St0)
    end;
parse(Buffer, St) ->
    case amqp_codec:decode_frame(Buffer, St#st.frame_max) of
        more ->
            {noreply, St#st{buffer = Buffer}};
        {ok, Frame, Rest} ->
            case handle_frame(Frame, St) of
                {noreply, St1} -> parse(Rest, St1);
                Stop -> Stop
            end;
        {error, {frame_too_large, Size, Max}} ->
            %% §4.2.3: a frame over the negotiated maximum is a FRAME_ERROR on
            %% the connection. Answering with a close (rather than dropping the
            %% socket) is what tells the client why.
            connection_error(501,
                             iolist_to_binary(
                               io_lib:format("FRAME_ERROR - frame size ~p over "
                                             "the negotiated maximum ~p",
                                             [Size, Max])),
                             0, 0, St);
        {error, Reason} ->
            {stop, {protocol_error, Reason}, St}
    end.

%% Every frame is processed inside one guard: a decode shape this adapter does
%% not understand must close the connection with 503 (the spec's frame-error
%% posture), not crash the process or continue on corrupt state (RQ-04/RQ-19).
%% The swallowed exception is logged -- a silent conversion would hide a real
%% bug behind a protocol error.
handle_frame(Frame, St) ->
    try do_handle_frame(Frame, St)
    catch
        Class:Reason:Stack ->
            logger:log(warning,
                       "amqp frame handling failed ~p:~p~n~p",
                       [Class, Reason, min_stack(Stack)]),
            connection_error(503, <<"FRAME_ERROR - unparseable frame">>, 0, 0, St)
    end.

min_stack(Stack) ->
    [E || E <- lists:sublist(Stack, 6)].

do_handle_frame(#{type := ?FRAME_HEARTBEAT}, St) ->
    {noreply, St};
do_handle_frame(#{type := ?FRAME_METHOD, channel := Channel,
                  payload := Payload}, St) ->
    {Class, Method, Args} = amqp_codec:decode_method(Payload),
    handle_method(Channel, Class, Method, Args, St);
do_handle_frame(#{type := ?FRAME_HEADER, channel := Channel,
                  payload := Payload}, St) ->
    handle_header(Channel, Payload, St);
do_handle_frame(#{type := ?FRAME_BODY, channel := Channel,
                  payload := Payload}, St) ->
    handle_body(Channel, Payload, St);
do_handle_frame(_Frame, St) ->
    %% AMQP 0-9-1 §2.3.5: the frame types are fixed; anything else is a
    %% protocol violation on the connection.
    connection_error(503, <<"FRAME_ERROR - unknown frame type">>, 0, 0, St).

%%%_* Handshake ------------------------------------------------------------

%% @doc Resolve the start-ok credential against the shared broker_security
%% identity table (S7) -- the same table MQTT uses.
%%
%% AMQP 0-9-1's PLAIN mechanism carries the response as `\0user\0password';
%% that is the shape this adapter reads.  `AMQPLAIN' and `EXTERNAL' are
%% accepted as "no credential offered" -- the former names a mechanism this
%% adapter does not implement, the latter defers to an external layer.
%%
%% A client that offers no usable credential stays anonymous unless the
%% deployment requires one.
authenticate(Mechanism, Response) ->
    case plain_credentials(Mechanism, Response) of
        {ok, {user_pass, User, Pass}} ->
            finish(broker_security:authenticate_conn({user_pass, User, Pass}));
        none ->
            case broker_security:auth_required(<<"amqp">>) of
                true -> {error, unauthenticated};
                false -> {ok, anonymous_identity()}
            end
    end.

plain_credentials(<<"PLAIN">>, Response) when is_binary(Response) ->
    case binary:split(Response, <<0>>, [global]) of
        %% An empty user AND password is what a client with no credentials
        %% sends -- that is "no credential offered", not a wrong one.
        [_, <<>>, <<>>] -> none;
        [_, User, Pass] -> {ok, {user_pass, User, Pass}};
        _ -> none
    end;
plain_credentials(_Mechanism, _Response) ->
    none.

finish({ok, Identity}) -> {ok, Identity};
finish({error, _}) -> {error, unauthenticated}.

anonymous_identity() ->
    #{principal => undefined, tenant_id => broker_security:default_tenant()}.

send_start(St) ->
    %% RQ-21: capabilities only name what is actually implemented. Everything
    %% not listed here (consumer_cancel_notify, direct_reply_to,
    %% exchange_exchange_bindings, per_consumer_qos, ...) is intentionally
    %% absent because the behavior behind it does not exist yet.
    %% The capability map (not a pre-encoded table) so `entry/2' emits a $F
    %% field table, which is what clients read server-properties.capabilities as.
    Props = amqp_codec:encode_table(
              #{<<"capabilities">> =>
                    #{<<"publisher_confirms">> => true,
                      <<"basic.nack">> => true,
                      <<"authentication_failure_close">> => true},
                <<"product">> => <<"UnifiedMQ">>,
                <<"version">> => <<"0.1.0">>,
                <<"platform">> => <<"Erlang">>}),
    Args = <<0:8, 9:8, Props/binary,
             (amqp_codec:encode_longstr(<<"PLAIN">>))/binary,
             (amqp_codec:encode_longstr(<<"en_US">>))/binary>>,
    {noreply, send_method(0, 10, 10, Args, St)}.

handle_method(0, 10, 11, Args, #st{phase = start} = St) ->
    %% connection.start-ok: client-properties, mechanism, response, locale.
    {_Props, Rest1} = amqp_codec:get_table(Args),
    {Mechanism, Rest2} = amqp_codec:get_shortstr(Rest1),
    {Response, Rest3} = amqp_codec:get_longstr(Rest2),
    {_Locale, _} = amqp_codec:get_shortstr(Rest3),
    case authenticate(Mechanism, Response) of
        {ok, Identity} ->
            St1 = St#st{phase = tune, tenant = maps:get(tenant_id, Identity),
                        principal = maps:get(principal, Identity)},
            %% MQ-17 #10: index this live session so a revocation can evict it,
            %% then re-check to close the revoke-vs-register race window.
            ok = broker_revocation:register_session(St1#st.principal, self()),
            case broker_security:revoked(St1#st.principal) of
                true ->
                    connection_error(403,
                                     <<"ACCESS_REFUSED - session revoked.">>,
                                     0, 0, St1);
                false ->
                    send_tune(St1)
            end;
        {error, _} ->
            %% authentication_failure_close (RQ-20): the close frame is
            %% reply-code(short) + reply-text(shortstr) + class-id + method-id.
            %% The old build encoded the reply CODE as a shortstr string, which
            %% every real client failed to parse.
            connection_error(403,
                             <<"ACCESS_REFUSED - Login was refused using "
                               "authentication mechanism PLAIN.">>,
                             0, 0, St)
    end;
handle_method(0, 10, 31, Args, #st{phase = tune} = St) ->
    %% connection.tune-ok: channel-max, frame-max, heartbeat. A zero from one
    %% peer means it cannot heartbeat, so the other peer's nonzero value wins.
    <<_ChannelMax:16, FrameMax:32, ClientHb:16>> = Args,
    ServerHb = server_heartbeat(),
    Negotiated = case {ServerHb, ClientHb} of
                     {0, 0} -> 0;
                     {0, Client} -> Client;
                     {Server, 0} -> Server;
                     _ -> min(ServerHb, ClientHb)
                 end,
    %% Stored in milliseconds for the watchdog timer; 0 stays 0 (disabled).
    St1 = St#st{phase = open,
                frame_max = min(?FRAME_MAX, max(4096, FrameMax)),
                heartbeat = Negotiated * 1000},
    %% The connection is established now: start the heartbeat watchdog.
    {noreply, arm_heartbeat(St1)};
handle_method(0, 10, 40, Args, #st{phase = open} = St) ->
    {VHost, Rest1} = amqp_codec:get_shortstr(Args),
    {_Capabilities, _Rest2} = amqp_codec:get_shortstr(Rest1),
    case amqp_topo:vhost_allowed(VHost) of
        true ->
            Args2 = amqp_codec:encode_shortstr(<<>>),
            St1 = send_method(0, 10, 41, Args2,
                              St#st{phase = ready, vhost = VHost}),
            {noreply, arm_tick(ensure_client(St1))};
        false ->
            connection_error(530, <<"NOT_ALLOWED - vhost not found">>,
                             10, 40, St)
    end;
handle_method(0, 10, 50, _Args, St) ->
    %% connection.close -> close-ok then stop.
    _ = send_method(0, 10, 51, <<>>, St),
    {stop, normal, St};
handle_method(0, 10, 51, _Args, St) ->
    {stop, normal, St};
handle_method(Channel, 20, 10, _Args, #st{phase = ready} = St) ->
    %% channel.open -> open-ok.
    Ch = maps:get(Channel, St#st.channels, #ch{}),
    {noreply, send_method(Channel, 20, 11, amqp_codec:encode_longstr(<<>>),
                          St#st{channels = (St#st.channels)#{Channel => Ch}})};
handle_method(Channel, 20, 40, _Args, St) ->
    %% channel.close from the client -> close-ok. §1.5.2.5: an unacked delivery
    %% belongs to its channel, so closing it hands every in-flight message back
    %% (requeued, redelivered=1 on the next delivery) before the consumer
    %% registrations go. Without this the claims stayed with a tag nothing would
    %% ever ack and `low' pinned until the whole connection died.
    {noreply, send_method(Channel, 20, 41, <<>>, close_channel(Channel, St))};
handle_method(_Channel, 20, 41, _Args, St) ->
    %% channel.close-ok (our answer to a server-side channel error).
    {noreply, St};
handle_method(Channel, Class, Method, Args, #st{phase = ready} = St)
  when Channel =/= 0 ->
    case maps:is_key(Channel, St#st.channels) of
        true -> handle_channel_method(Channel, Class, Method, Args, St);
        false -> {noreply, St}
    end;
%% AMQP 0-9-1: an unknown method is an exception, never a silent drop.
%% Channel-level 540 NOT_IMPLEMENTED for channels, connection-level 503 for
%% channel 0 (RQ-19).
handle_method(0, Class, Method, _Args, St) ->
    connection_error(503,
                     unknown_method_text(Class, Method, <<"COMMAND_INVALID">>),
                     Class, Method, St);
handle_method(Channel, Class, Method, _Args, St) ->
    channel_error(Channel, 540,
                  unknown_method_text(Class, Method, <<"NOT_IMPLEMENTED">>),
                  Class, Method, St).

unknown_method_text(Class, Method, Prefix) ->
    iolist_to_binary(
      io_lib:format("~ts - method ~w-~w is not implemented", [Prefix, Class, Method])).

handle_channel_method(Channel, 40, 10, Args, St) ->
    %% exchange.declare
    <<_Ticket:16, Rest0/binary>> = Args,
    {Exchange, Rest1} = amqp_codec:get_shortstr(Rest0),
    {Type, Rest2} = amqp_codec:get_shortstr(Rest1),
    {[Passive, Durable, Auto, Internal, NoWait], Rest3} = amqp_codec:get_bits(Rest2, 5),
    {_Table, _} = amqp_codec:get_table(Rest3),
    case {Passive, amqp_topo:exchange_type(Exchange, St#st.vhost)} of
        {true, {error, no_exchange}} ->
            channel_error(Channel, 404, <<"NOT_FOUND - no exchange">>, 40, 10, St);
        {true, {ok, _}} ->
            {noreply, reply_ok(Channel, 40, 11, NoWait, St)};
        {false, _} ->
            case amqp_topo:declare_exchange(Exchange, Type, Durable, Auto, Internal,
                                          St#st.vhost, St#st.tenant) of
                ok -> {noreply, reply_ok(Channel, 40, 11, NoWait, St)};
                {ok, _} -> {noreply, reply_ok(Channel, 40, 11, NoWait, St)};
                {error, Reason} -> channel_error(Channel, 406, reason(Reason), 40, 10, St)
            end
    end;
handle_channel_method(Channel, 40, 20, Args, St) ->
    %% exchange.delete
    <<_Ticket:16, Rest0/binary>> = Args,
    {Exchange, Rest1} = amqp_codec:get_shortstr(Rest0),
    {[IfUnused, NoWait], _} = amqp_codec:get_bits(Rest1, 2),
    case amqp_topo:delete_exchange(Exchange, IfUnused, St#st.vhost) of
        ok -> {noreply, reply_ok(Channel, 40, 21, NoWait, St)};
        {error, in_use} ->
            channel_error(Channel, 406, <<"PRECONDITION_FAILED - exchange in use">>,
                          40, 20, St);
        {error, no_exchange} ->
            channel_error(Channel, 404, <<"NOT_FOUND - no exchange">>, 40, 20, St);
        {error, default_exchange} ->
            channel_error(Channel, 403, <<"ACCESS_REFUSED - default exchange">>,
                          40, 20, St)
    end;
handle_channel_method(Channel, 50, 10, Args, St) ->
    %% queue.declare
    <<_Ticket:16, Rest0/binary>> = Args,
    {Queue0, Rest1} = amqp_codec:get_shortstr(Rest0),
    {[Passive, Durable, Exclusive, Auto, NoWait], Rest2} = amqp_codec:get_bits(Rest1, 5),
    {_Table, _} = amqp_codec:get_table(Rest2),
    declare_queue(Channel, Queue0, Durable, Exclusive, Auto, NoWait, St, Passive);
handle_channel_method(Channel, 50, 20, Args, St) ->
    %% queue.bind
    <<_Ticket:16, Rest0/binary>> = Args,
    {Queue, Rest1} = amqp_codec:get_shortstr(Rest0),
    {Exchange, Rest2} = amqp_codec:get_shortstr(Rest1),
    {RK, Rest3} = amqp_codec:get_shortstr(Rest2),
    {[NoWait], Rest4} = amqp_codec:get_bits(Rest3, 1),
    {Table, _} = amqp_codec:get_table(Rest4),
    case amqp_topo:queue_exists(Queue, St#st.vhost) of
        false ->
            channel_error(Channel, 404, <<"NOT_FOUND - no queue">>, 50, 20, St);
        true ->
            case queue_owned(Queue, St) of
                false -> queue_access_denied(Channel, 50, 20, Queue, St);
                true ->
                    case amqp_topo:bind(Exchange, Queue, RK, Table, St#st.vhost) of
                        ok -> {noreply, reply_ok(Channel, 50, 21, NoWait, St)};
                        {error, {invalid_x_match, _}} ->
                            channel_error(Channel, 406,
                                          <<"PRECONDITION_FAILED - invalid x-match">>,
                                          50, 20, St);
                        {error, Reason} ->
                            channel_error(Channel, 404, reason(Reason), 50, 20, St)
                    end
            end
    end;
handle_channel_method(Channel, 50, 50, Args, St) ->
    %% queue.unbind: a missing binding is NOT_FOUND, not a crash (RQ-19).
    <<_Ticket:16, Rest0/binary>> = Args,
    {Queue, Rest1} = amqp_codec:get_shortstr(Rest0),
    {Exchange, Rest2} = amqp_codec:get_shortstr(Rest1),
    {RK, Rest3} = amqp_codec:get_shortstr(Rest2),
    {Table, _} = amqp_codec:get_table(Rest3),
    case amqp_topo:queue_exists(Queue, St#st.vhost) of
        false ->
            channel_error(Channel, 404, <<"NOT_FOUND - no queue">>, 50, 50, St);
        true ->
            case queue_owned(Queue, St) of
                false -> queue_access_denied(Channel, 50, 50, Queue, St);
                true ->
                    case amqp_topo:unbind(Exchange, Queue, RK, Table, St#st.vhost) of
                        ok -> {noreply, send_method(Channel, 50, 51, <<>>, St)};
                        {error, Reason} ->
                            channel_error(Channel, 404, reason(Reason), 50, 50, St)
                    end
            end
    end;
handle_channel_method(Channel, 50, 30, Args, St) ->
    %% queue.purge: existence errors win over no-wait (RQ-12). Success is
    %% returned only after the queue cursor's synchronous durability barrier.
    <<_Ticket:16, Rest0/binary>> = Args,
    {Queue, Rest1} = amqp_codec:get_shortstr(Rest0),
    {[NoWait], _} = amqp_codec:get_bits(Rest1, 1),
    case queue_access_generation(Queue, St) of
        {error, Reason} ->
            queue_operation_error(Channel, 50, 30, Queue, Reason, St);
        {ok, Generation} ->
            queue_purge(Channel, Queue, NoWait, Generation, St)
    end;
handle_channel_method(Channel, 50, 40, Args, St) ->
    %% queue.delete
    <<_Ticket:16, Rest0/binary>> = Args,
    {Queue, Rest1} = amqp_codec:get_shortstr(Rest0),
    {[IfUnused, IfEmpty, NoWait], _} = amqp_codec:get_bits(Rest1, 3),
    case queue_access_generation(Queue, St) of
        {error, Reason} ->
            queue_operation_error(Channel, 50, 40, Queue, Reason, St);
        {ok, Generation} ->
            case acl_allowed(admin, queue_filter(Queue, St), St) of
                false ->
                    broker_metrics:inc(authz_failures),
                    logger:warning("amqp delete not authorized queue=~p "
                                   "principal=~p", [Queue, St#st.principal]),
                    channel_error(Channel, 403, <<"ACCESS_REFUSED">>, 50, 40, St);
                true ->
                    Tenant = St#st.tenant,
                    Delete = fun() ->
                                    case queue_ready(Queue, St) of
                                        {ok, Ready} when IfEmpty andalso Ready > 0 ->
                                            {error, queue_not_empty};
                                        {ok, _} ->
                                            broker_subscription:delete_queue(
                                              storage_queue(Queue, St), Tenant);
                                        {error, _} = Error -> Error
                                    end
                            end,
                    case amqp_topo:delete_queue_guarded(
                           Queue, Tenant, self(), Generation, IfUnused, Delete,
                           St#st.vhost) of
                        ok ->
                            St1 = reply_ok(Channel, 50, 41, NoWait, <<0:32>>, St),
                            {noreply, cancel_queue_consumers(Queue, St1)};
                        {error, in_use} ->
                            channel_error(Channel, 406,
                                          <<"PRECONDITION_FAILED - queue in use">>,
                                          50, 40, St);
                        {error, Reason} ->
                            queue_operation_error(Channel, 50, 40, Queue, Reason, St)
                    end
            end
    end;
handle_channel_method(Channel, 60, 10, Args, St) ->
    %% basic.qos
    <<_PrefetchSize:32, PrefetchCount:16, _Global:8>> = Args,
    Ch = ch(Channel, St),
    {noreply, send_method(Channel, 60, 11, <<>>,
                          put_ch(Channel, Ch#ch{prefetch = PrefetchCount}, St))};
handle_channel_method(Channel, 60, 20, Args, St) ->
    %% basic.consume
    <<_Ticket:16, Rest0/binary>> = Args,
    {Queue, Rest1} = amqp_codec:get_shortstr(Rest0),
    {Tag0, Rest2} = amqp_codec:get_shortstr(Rest1),
    {[NoLocal, NoAck, Exclusive, NoWait], Rest3} = amqp_codec:get_bits(Rest2, 4),
    {_Table, _} = amqp_codec:get_table(Rest3),
    Tag = case Tag0 of
              <<>> -> <<"ctag-", (integer_to_binary(erlang:unique_integer([positive])))/binary>>;
              _ -> Tag0
          end,
    case amqp_topo:queue_exists(Queue, St#st.vhost) of
        false ->
            channel_error(Channel, 404, <<"NOT_FOUND - no queue">>, 60, 20, St);
        true ->
            case queue_owned(Queue, St) of
                false -> queue_access_denied(Channel, 60, 20, Queue, St);
                true -> subscribe_queue(Channel, Queue, Tag, NoLocal, NoAck,
                                        Exclusive, NoWait, St)
            end
    end;
handle_channel_method(Channel, 60, 30, Args, St) ->
    %% basic.cancel: an unknown consumer tag is a 404 channel error
    %% (RabbitMQ behavior; the old build silently answered success).
    {Tag, Rest1} = amqp_codec:get_shortstr(Args),
    {[NoWait], _} = amqp_codec:get_bits(Rest1, 1),
    Ch = ch(Channel, St),
    case maps:take(Tag, Ch#ch.consumers) of
        {#{ref := Ref}, Consumers} ->
            %% §1.8.3.2: cancelling a consumer stops new deliveries only. The
            %% messages it already has in flight are still the client's to ack
            %% or reject, so the deliveries map and the cursor claims must be
            %% left alone; a rejected one is requeued with redelivered=1.
            %%
            %% Do not unconditionally call `broker_subscription:leave/2': the
            %% group is keyed by (queue, client), so other consumer tags and
            %% in-flight deliveries on this connection can still need the SubRef.
            St1 = clear_no_local(Channel, Tag,
                                 put_ch(Channel, Ch#ch{consumers = Consumers}, St)),
            ok = amqp_topo:unregister_consumer(self(), Channel, Tag),
            maybe_leave_subscription(Ref, St1),
            {noreply, reply_ok(Channel, 60, 31, NoWait, amqp_codec:encode_shortstr(Tag), St1)};
        error ->
            channel_error(Channel, 404,
                          <<"NOT_FOUND - no consumer tag ">>, 60, 30, St)
    end;
handle_channel_method(Channel, 60, 40, Args, St) ->
    %% basic.publish: remember exchange/routing key/mandatory until the header
    %% and body frames arrive. `immediate' was removed from mainstream clients
    %% and RabbitMQ refuses it; refusing with 540 is the honest answer (RQ-05).
    <<_Ticket:16, Rest0/binary>> = Args,
    {Exchange, Rest1} = amqp_codec:get_shortstr(Rest0),
    {RK, Rest2} = amqp_codec:get_shortstr(Rest1),
    {[Mandatory, Immediate], _} = amqp_codec:get_bits(Rest2, 2),
    case amqp_topo:exchange_type(Exchange, St#st.vhost) of
        {error, no_exchange} ->
            channel_error(Channel, 404, <<"NOT_FOUND - no exchange">>, 60, 40, St);
        {ok, _} when Immediate =:= true ->
            channel_error(Channel, 540,
                          <<"NOT_IMPLEMENTED - immediate publishing">>, 60, 40, St);
        {ok, _} ->
            Ch = ch(Channel, St),
            {noreply,
             put_ch(Channel, Ch#ch{pending = {Exchange, RK, bitval(Mandatory), 0, <<>>}}, St)}
    end;
handle_channel_method(Channel, 60, 70, Args, St) ->
    %% basic.get: claim one message off the queue, or get-empty when it has
    %% none (RQ-09; the old build always answered get-empty).
    <<_Ticket:16, Rest0/binary>> = Args,
    {Queue, Rest1} = amqp_codec:get_shortstr(Rest0),
    {[NoAck], _} = amqp_codec:get_bits(Rest1, 1),
    case acl_allowed(subscribe, queue_filter(Queue, St), St) of
        false ->
            broker_metrics:inc(authz_failures),
            logger:warning("amqp get not authorized queue=~p "
                           "principal=~p", [Queue, St#st.principal]),
            channel_error(Channel, 403, <<"ACCESS_REFUSED">>, 60, 70, St);
        true ->
            case queue_access_generation(Queue, St) of
                {error, Reason} ->
                    queue_operation_error(Channel, 60, 70, Queue, Reason, St);
                {ok, Generation} ->
                    {noreply, basic_get(Channel, Queue, bitval(NoAck), Generation, St)}
            end
    end;
handle_channel_method(Channel, 60, 80, Args, St) ->
    %% basic.ack
    <<Tag:64, Rest/binary>> = Args,
    {[Multiple], _} = amqp_codec:get_bits(Rest, 1),
    {noreply, ack_deliveries(Channel, Tag, Multiple, ack, 80, St)};
handle_channel_method(Channel, 60, 90, Args, St) ->
    %% basic.reject
    <<Tag:64, Rest/binary>> = Args,
    {[Requeue], _} = amqp_codec:get_bits(Rest, 1),
    {noreply, ack_deliveries(Channel, Tag, false,
                             case Requeue of true -> release; false -> ack end,
                             90, St)};
handle_channel_method(Channel, 60, 120, Args, St) ->
    %% basic.nack
    <<Tag:64, Rest/binary>> = Args,
    {[Multiple, Requeue], _} = amqp_codec:get_bits(Rest, 2),
    {noreply, ack_deliveries(Channel, Tag, Multiple,
                             case Requeue of true -> release; false -> ack end,
                             120, St)};
handle_channel_method(Channel, 60, 110, Args, St) ->
    {[Requeue], _} = amqp_codec:get_bits(Args, 1),
    {noreply, basic_recover(Channel, Requeue, St)};
%% confirm.select (class 85): switch the channel to confirm mode; every
%% completed publish then owes the client a basic.ack/basic.nack (RQ-07; the
%% old build dropped the method silently and clients waited forever).
handle_channel_method(Channel, 85, 10, Args, St) ->
    {[NoWait], _} = amqp_codec:get_bits(Args, 1),
    Ch = ch(Channel, St),
    case Ch#ch.tx of
        true ->
            channel_error(Channel, 406,
                          <<"PRECONDITION_FAILED - cannot use confirm in tx mode">>,
                          85, 10, St);
        false ->
            %% confirm.select is idempotent: a second call must NOT reset the
            %% sequence. Resetting would reissue tags the client was already promised
            %% (confirm tags start at 1 per channel), so two publishes would share a
            %% tag and the client's outstanding-confirm bookkeeping would desync.
            Seq = case Ch#ch.confirm of true -> Ch#ch.confirm_seq; false -> 0 end,
            St1 = put_ch(Channel, Ch#ch{confirm = true, confirm_seq = Seq}, St),
            {noreply, reply_ok(Channel, 85, 11, NoWait, St1)}
    end;
handle_channel_method(Channel, 90, 10, <<>>, St) ->
    Ch = ch(Channel, St),
    case Ch#ch.confirm of
        true ->
            channel_error(Channel, 406,
                          <<"PRECONDITION_FAILED - cannot use tx in confirm mode">>,
                          90, 10, St);
        false ->
            {noreply, reply_ok(Channel, 90, 11, false,
                               put_ch(Channel, Ch#ch{tx = true}, St))}
    end;
handle_channel_method(Channel, 90, 20, <<>>, St) ->
    {noreply, tx_finish(Channel, commit, St)};
handle_channel_method(Channel, 90, 30, <<>>, St) ->
    {noreply, tx_finish(Channel, rollback, St)};
handle_channel_method(Channel, Class, Method, _Args, St) ->
    %% A method inside a known class but not implemented by this adapter.
    {noreply, send_channel_error(Channel, 540,
                                 unknown_method_text(Class, Method,
                                                     <<"NOT_IMPLEMENTED">>),
                                 Class, Method, St)}.

reply_ok(_Channel, _Class, _Method, true, St) ->
    St;
reply_ok(Channel, Class, Method, false, St) ->
    send_method(Channel, Class, Method, <<>>, St).

reply_ok(_Channel, _Class, _Method, true, _Args, St) ->
    St;
reply_ok(Channel, Class, Method, false, Args, St) ->
    send_method(Channel, Class, Method, Args, St).

tx_finish(Channel, Action, St) ->
    Ch = ch(Channel, St),
    case Ch#ch.tx of
        false ->
            Method = case Action of commit -> 20; rollback -> 30 end,
            send_channel_error(Channel, 540,
                               <<"PRECONDITION_FAILED - no transaction selected">>,
                               90, Method, St);
        true ->
            {St1, Ok, Remaining} = case Action of
                                       commit -> commit_tx(Channel, Ch, St);
                                       rollback -> {St, true, []}
                                   end,
            case maps:is_key(Channel, St1#st.channels) of
                false ->
                    St1;
                true ->
                    Ch1 = ch(Channel, St1),
                    Ch2 = case Action of
                              rollback ->
                                  Restored = maps:from_list(
                                               [{T, {Ref, P, O, Generation}}
                                                || {T, _Mode, Ref, P, O, Generation}
                                                   <- Ch#ch.tx_acks]),
                                  Ch1#ch{deliveries = maps:merge(Ch1#ch.deliveries,
                                                                 Restored),
                                         tx_publishes = [], tx_acks = []};
                              commit ->
                                  Ch1#ch{tx_publishes = [], tx_acks = Remaining}
                          end,
                    St2 = put_ch(Channel, Ch2, St1),
                    case Ok of
                        false ->
                            Method = case Action of commit -> 20; rollback -> 30 end,
                            send_channel_error(
                              Channel, 406,
                              <<"PRECONDITION_FAILED - transaction operation failed">>,
                              90, Method, St2);
                        true ->
                            Method = case Action of commit -> 21; rollback -> 31 end,
                            reply_ok(Channel, 90, Method, false, St2)
                    end
            end
    end.

commit_tx(Channel, Ch, St) ->
    {St1, AcksOk, Remaining} = lists:foldl(
      fun({T, Mode, Ref, P, O, Generation}, {Acc, AllOk, Failed}) ->
              case complete_delivery(Mode, Ref, P, O, Acc#st.client_id,
                                     Generation, Acc) of
                  {ok, Acc1} -> {Acc1, AllOk, Failed};
                  {error, Acc1} ->
                      {Acc1, false, [{T, Mode, Ref, P, O, Generation} | Failed]}
              end
      end, {St, true, []}, Ch#ch.tx_acks),
    {St2, PublishesOk} = lists:foldl(
      fun({Exchange, RK, Mandatory, Body, Headers, Props}, {Acc, AllOk}) ->
              {Acc1, StoreOk} = publish(Channel, Exchange, RK, Mandatory, Body,
                                        Headers, Props, Acc),
              {Acc1, AllOk andalso StoreOk}
      end, {St1, true}, lists:reverse(Ch#ch.tx_publishes)),
    {St2, AcksOk andalso PublishesOk, Remaining}.

handle_header(Channel, Payload, St) ->
    case amqp_codec:decode_content_header(Payload) of
        {60, _Weight, BodySize, PropsBin} ->
            Ch = ch(Channel, St),
            case Ch#ch.pending of
                {Exchange, RK, Mandatory, _Old, _Acc} ->
                    {Props, _Rest} = amqp_codec:decode_properties(PropsBin),
                    Ch1 = Ch#ch{pending = {Exchange, RK, Mandatory, BodySize, <<>>},
                                pending_props = Props,
                                headers = props_to_headers(Props)},
                    St1 = put_ch(Channel, Ch1, St),
                    case BodySize of
                        0 -> {noreply, complete_publish(Channel, St1)};
                        _ -> {noreply, St1}
                    end;
                undefined ->
                    {noreply, St}
            end;
        _ ->
            {noreply, St}
    end.

%% AMQP basic-properties -> the broker's protocol-neutral header map. The
%% `headers' table is exactly where a CloudEvents client puts `ce-*' keys
%% (project binding, docs/protocol-compatibility.md §4.10); `content_type'
%% becomes the ordinary `content-type' header so the shared binding decoder
%% sees the same shape as the other protocols. The FULL property map also
%% rides `proto_meta' (see complete_publish) so a consumer reads back
%% correlation_id, reply_to & co. unchanged (RQ-03).
props_to_headers(Props) ->
    Table = case maps:get(headers, Props, #{}) of
                T when is_map(T) -> T;
                _ -> #{}
            end,
    case maps:get(content_type, Props, undefined) of
        undefined -> Table;
        CT -> Table#{<<"content-type">> => CT}
    end.

headers_to_props(#{<<"content-type">> := CT} = Headers) ->
    Table = maps:remove(<<"content-type">>, Headers),
    #{content_type => CT, headers => Table};
headers_to_props(Headers) when map_size(Headers) > 0 ->
    #{headers => Headers};
headers_to_props(_) ->
    #{}.

handle_body(Channel, Payload, St) ->
    Ch = ch(Channel, St),
    case Ch#ch.pending of
        {Exchange, RK, Mandatory, Size, Acc} ->
            Acc1 = <<Acc/binary, Payload/binary>>,
            case byte_size(Acc1) >= Size of
                true ->
                    <<Body:Size/binary, _/binary>> = Acc1,
                    Ch1 = Ch#ch{pending = {Exchange, RK, Mandatory, Size, Body}},
                    St1 = put_ch(Channel, Ch1, St),
                    {noreply, complete_publish(Channel, St1)};
                false ->
                    {noreply,
                     put_ch(Channel, Ch#ch{pending = {Exchange, RK, Mandatory, Size, Acc1}}, St)}
            end;
        undefined ->
            {noreply, St}
    end.

complete_publish(Channel, St0) ->
    Ch0 = ch(Channel, St0),
    case Ch0#ch.pending of
        {Exchange, RK, Mandatory, _Size, Body} ->
            Props = Ch0#ch.pending_props,
            Headers = Ch0#ch.headers,
            case Ch0#ch.tx of
                true ->
                    Buffered = [{Exchange, RK, Mandatory, Body, Headers, Props}
                                | Ch0#ch.tx_publishes],
                    put_ch(Channel,
                           Ch0#ch{pending = undefined, headers = #{},
                                  pending_props = #{}, tx_publishes = Buffered},
                           St0);
                false ->
                    {St1, StoreOk} = publish(Channel, Exchange, RK, Mandatory, Body,
                                             Headers, Props, St0),
                    case maps:is_key(Channel, St1#st.channels) of
                        false ->
                            St1;
                        true ->
                            Ch1 = ch(Channel, St1),
                            Ch2 = Ch1#ch{pending = undefined, headers = #{},
                                         pending_props = #{}},
                            St2 = put_ch(Channel, Ch2, St1),
                            %% Confirm mode (RQ-07): a monotonically increasing tag answers
                            %% every publish -- ack after the store, nack on failure. A
                            %% mandatory unroutable message still gets its ack after the
                            %% return, matching RabbitMQ.
                            case Ch2#ch.confirm of
                                true ->
                                    Tag = Ch2#ch.confirm_seq + 1,
                                    ConfirmSt = put_ch(Channel, Ch2#ch{confirm_seq = Tag}, St2),
                                    case StoreOk of
                                        true ->
                                            send_method(Channel, 60, 80, <<Tag:64, 0:8>>, ConfirmSt);
                                        false ->
                                            send_method(Channel, 60, 120, <<Tag:64, 0:8, 0:8>>,
                                                        ConfirmSt)
                                    end;
                                false ->
                                    St2
                            end
                    end
            end;
        undefined ->
            St0
    end.

%%%_* Publish ---------------------------------------------------------------

%% Returns {St, StoreOk}. A mandatory publish with no queue gets basic.return
%% before anything is stored (RQ-05: the old build dropped it silently).
publish(Channel, Exchange, RK, Mandatory, Body, Headers, Props, St0) ->
    RouteHeaders = case maps:get(headers, Props, #{}) of
                       Table when is_map(Table) -> Table;
                       _ -> #{}
                   end,
    case amqp_topo:exchange_info(Exchange, St0#st.vhost) of
        {error, no_exchange} ->
            {send_channel_error(Channel, 404,
                                <<"NOT_FOUND - no exchange">>, 60, 40, St0), false};
        {ok, #{internal := true}} ->
            {send_channel_error(Channel, 403,
                                <<"ACCESS_REFUSED - internal exchange">>, 60, 40, St0), false};
        _ ->
            publish_route(Channel, Exchange, RK, Mandatory, Body, Headers, Props,
                          RouteHeaders, St0)
    end.

publish_route(Channel, Exchange, RK, Mandatory, Body, Headers, Props, RouteHeaders, St0) ->
    Queues = amqp_topo:queues_for(Exchange, RK, RouteHeaders, St0#st.vhost),
    St1 = case Mandatory =:= 1 andalso Queues =:= [] of
              true -> basic_return(Channel, Exchange, RK, Body, Props, St0);
              false -> St0
          end,
    %% ACL gate (broker_security:authorize/2): AMQP authenticates a principal and
    %% tenant at connection start-ok but, before this, the publish and subscribe
    %% paths never consulted the ACL -- an authenticated user could write any
    %% queue regardless of the rule list, and only the bare `deny' posture at
    %% CONNECT bit. A publish fans out to every bound queue, and the destination
    %% the message is stored/fetched under is per queue (`amqp/<queue>',
    %% amqp_conn:queue_filter/1), so authorise the write against each target
    %% destination. Check them all *before* storing to any: a denial on one
    %% bound queue refuses the whole publish with AMQP's own channel-level
    %% access-refusal (403) and stores nothing, rather than half-writing it.
    %% An anonymous connection (principal undefined) stays out of the ACL under
    %% `allow' and rule-list postures and is refused only under `deny', identical
    %% to NATS/Kafka/Pulsar, so the default `allow' posture does not break
    %% anonymous produce.
    case first_denied_queue(Queues, St1) of
        none ->
            {St2, Ok} =
                lists:foldl(
                  fun(Q, {Acc, AllOk}) ->
                          case publish_to_queue(Channel, Q, Exchange, RK, Body,
                                                Headers, Props, Acc) of
                              {ok, Acc1} -> {Acc1, AllOk};
                              {{error, Reason}, Acc1} ->
                                  logger:log(warning,
                                             "amqp publish to ~ts failed: ~p",
                                             [Q, Reason]),
                                  {Acc1, false}
                          end
                  end, {St1, true}, Queues),
            {St2, Ok};
        DeniedQ ->
            broker_metrics:inc(authz_failures),
            logger:warning("amqp publish not authorized queue=~p principal=~p",
                           [DeniedQ, St1#st.principal]),
            {send_channel_error(Channel, 403,
                                <<"ACCESS_REFUSED - publish not authorized">>,
                                60, 40, St1), false}
    end.

%% The first target queue whose `amqp/<queue>' destination the ACL refuses, or
%% `none' if every target is allowed. Checked up front so a multi-queue fanout
%% is refused whole (no partial write).
first_denied_queue([], _St) ->
    none;
first_denied_queue([Q | Qs], St) ->
    case queue_owned(Q, St) andalso acl_allowed(publish, queue_filter(Q, St), St) of
        true -> first_denied_queue(Qs, St);
        false -> Q
    end.

basic_return(Channel, Exchange, RK, Body, Props, St) ->
    %% basic.return = reply-code + reply-text + exchange + routing-key, then
    %% the content header/body frames of the returned message.
    Args = <<312:16, (amqp_codec:encode_shortstr(<<"NO_ROUTE">>))/binary,
             (amqp_codec:encode_shortstr(Exchange))/binary,
             (amqp_codec:encode_shortstr(RK))/binary>>,
    St1 = send_method(Channel, 60, 50, Args, St),
    send_content(Channel, Body, Props, St1).

publish_to_queue(Channel, Queue, Exchange, RK, Body, Headers, Props, St) ->
    Destination = queue_filter(Queue, St),
    Meta0 = #{<<"amqp">> => #{<<"exchange">> => Exchange,
                              <<"routing_key">> => RK,
                              <<"queue">> => Queue,
                              <<"publisher">> => St#st.publisher}},
    %% RQ-03: the full basic-property map travels in `proto_meta', so a
    %% consumer reads back what the publisher sent (RPC needs this).
    Meta = case Props of
               P when is_map(P), map_size(P) > 0 -> Meta0#{<<"amqp_props">> => P};
               _ -> Meta0
           end,
    Msg = #broker_message{message_id = message_id(),
                          tenant_id = St#st.tenant,
                          destination = Destination,
                          partition_id = 0,
                          payload = Body,
                          payload_encoding = raw,
                          headers = Headers,
                          proto_meta = Meta,
                          persistence = durable,
                          reliability = fsync,
                          created_at = erlang:system_time(millisecond),
                          expires_at = undefined,
                          event = undefined},
    Ctx = #route_ctx{tenant_id = St#st.tenant,
                     publisher = St#st.client_id,
                     reliability = fsync},
    case broker_event:apply_policy(Msg) of
        {ok, Accepted} ->
            case route_and_store(Destination, Accepted, Ctx) of
                {ok, _Stored} -> {ok, St};
                {error, Reason} -> {{error, Reason}, St}
            end;
        {error, EventReason} ->
            %% AMQP 0-9-1 basic.publish has no per-message negative ack; the
            %% honest signal is a channel error, not a silent drop.
            Text = iolist_to_binary(
                     io_lib:format("cloudevent rejected: ~p", [EventReason])),
            St1 = send_channel_error(Channel, 406, Text, 60, 40, St),
            {{error, {cloudevent, EventReason}}, St1}
    end.

route_and_store(Destination, Msg, Ctx) ->
    case broker_router:env() of
        {ok, Env} ->
            Backend = application:get_env(broker_router, backend, broker_router_hash),
            case Backend:route(Destination, Ctx, Env) of
                {ok, Routes} -> store_routes(Routes, Msg, 0);
                {error, Reason} -> {error, {route, Reason}}
            end;
        {error, Reason} ->
            {error, {router_env, Reason}}
    end.

store_routes([], _Msg, Stored) when Stored > 0 ->
    {ok, Stored};
store_routes([], _Msg, 0) ->
    %% Routed but nothing stored: not an append failure per se, but nothing
    %% durable happened, so a confirm must not ack it.
    {error, nothing_stored};
store_routes([{P, Refs} | Rest], Msg, Stored) ->
    PartitionMsg = Msg#broker_message{partition_id = P},
    try broker_queue:append(P, PartitionMsg, fsync) of
        {ok, Offset} ->
            _ = try
                broker_subscription:dispatch(Refs,
                {P, Offset, PartitionMsg})
            catch
                _:_ -> ok
            end,
            store_routes(Rest, Msg, Stored + 1);
        _ ->
            store_routes(Rest, Msg, Stored)
    catch
        Class:Reason -> {error, {append_crashed, {Class, Reason}}}
    end.

%%%_* Delivery --------------------------------------------------------------

pull_all(St) ->
    Consumers = all_consumers(St),
    lists:foldl(fun({Channel, Tag, Consumer}, Acc) ->
                        pull_consumer(Channel, Tag, Consumer, Acc)
                end, St, Consumers).

all_consumers(St) ->
    lists:flatmap(
      fun({Channel, #ch{consumers = Cs}}) ->
              [{Channel, Tag, C} || {Tag, C} <- maps:to_list(Cs)]
      end, maps:to_list(St#st.channels)).

maybe_leave_subscription(Ref, St) ->
    InUse = lists:any(fun({_Channel, _Tag, #{ref := R}}) -> R =:= Ref end,
                      all_consumers(St)) orelse
        lists:any(
          fun({_Channel, #ch{deliveries = Deliveries}}) ->
                  lists:any(fun({R, _P, _O, _Generation}) -> R =:= Ref end,
                            maps:values(Deliveries))
          end, maps:to_list(St#st.channels)),
    case InUse of
        true -> ok;
        false ->
            _ = try broker_subscription:leave(Ref, St#st.client_id)
                catch _:_ -> ok
            end
    end.

consumer_current(Ref, undefined) ->
    broker_subscription:generation(Ref) =:= undefined;
consumer_current(Ref, Generation) ->
    broker_subscription:generation(Ref) =:= Generation.

retire_consumer(Channel, Tag, St) ->
    Ch = ch(Channel, St),
    case maps:take(Tag, Ch#ch.consumers) of
        {#{ref := Ref, queue := Queue, generation := Generation}, Consumers} ->
            Args = <<(amqp_codec:encode_shortstr(Tag))/binary, 0:8>>,
            St1 = clear_no_local(
                    Channel, Tag,
                    put_ch(Channel, Ch#ch{consumers = Consumers},
                           St#st{deleted_refs = (St#st.deleted_refs)#{Queue => Generation}})),
            St2 = send_method(Channel, 60, 30, Args, St1),
            ok = amqp_topo:unregister_consumer(self(), Channel, Tag),
            maybe_leave_subscription(Ref, St2),
            St2;
        error ->
            St
    end.

clear_no_local(Channel, Tag, St) ->
    Remaining = maps:filter(
                  fun(Key, _) ->
                          not (element(1, Key) =:= Channel andalso
                               element(4, Key) =:= Tag)
                  end, St#st.no_local_excluded),
    St#st{no_local_excluded = Remaining}.

%% basic.get must not re-join a replacement queue through a stale consumer on
%% any channel. Retire every stale registration for this queue; a live one may
%% share its fenced ref, while an all-stale set makes this get empty.
queue_consumer(Queue, St) ->
    case maps:find(Queue, St#st.deleted_refs) of
        {ok, OldGeneration} ->
            Ref = broker_subscription:queue_ref(storage_queue(Queue, St),
                                                St#st.tenant),
            Current = broker_subscription:generation(Ref),
            {St, case OldGeneration =:= Current of true -> none; false -> stale end};
        error ->
            queue_consumer_live(Queue, St)
    end.

queue_consumer_live(Queue, St) ->
    Matches = [{Channel, Tag, Consumer} ||
                  {Channel, Tag, #{queue := Q} = Consumer} <- all_consumers(St),
                  Q =:= Queue],
    {Live, Stale} = lists:partition(
                      fun({_Channel, _Tag, Consumer}) ->
                              consumer_current(maps:get(ref, Consumer),
                                               maps:get(generation, Consumer,
                                                        undefined))
                      end, Matches),
    St1 = lists:foldl(fun({Channel, Tag, _Consumer}, Acc) ->
                              retire_consumer(Channel, Tag, Acc)
                      end, St, Stale),
    case {Live, Stale} of
        {[], []} -> {St1, none};
        {[], _} -> {St1, stale};
        {[{_Channel, _Tag, #{ref := Ref} = Consumer} | _], _} ->
            Generation = maps:get(generation, Consumer, undefined),
            {St1, {ok, Ref, Generation}}
    end.

pull_consumer(Channel, Tag, #{ref := Ref, no_ack := NoAck, queue := Queue} = Consumer,
              St) ->
    Generation = maps:get(generation, Consumer, undefined),
    case consumer_current(Ref, Generation) of
        true ->
            lists:foldl(
              fun(P, Acc) ->
                      case room(Channel, NoAck, Acc) of
                          0 -> Acc;
                          Max -> pull_partition(Channel, Tag, Ref, Queue, Consumer,
                                                Max, P, Generation, Acc)
                      end
              end, St, broker_queue:partition_ids());
        false ->
            retire_consumer(Channel, Tag, St)
    end.

%% Legacy non-queue subscriptions have no generation and keep their original
%% API. The worker still rejects generationless claims for queue-owned refs.
subscription_claim(Ref, P, Max, Client, Generation) ->
    subscription_claim(Ref, P, Max, Client, Generation, #{}).

subscription_claim(Ref, P, Max, Client, undefined, _Excluded) ->
    broker_subscription:claim(Ref, P, Max, Client);
subscription_claim(Ref, P, Max, Client, Generation, Excluded)
  when is_integer(Generation) ->
    broker_subscription:claim(Ref, P, Max, Client, Generation, Excluded).

subscription_ack(Ref, P, O, Client, undefined) ->
    broker_subscription:ack(Ref, P, O, Client);
subscription_ack(Ref, P, O, Client, Generation) when is_integer(Generation) ->
    broker_subscription:ack(Ref, P, O, Client, Generation).

subscription_release(Ref, P, Offsets, Client, undefined) ->
    broker_subscription:release(Ref, P, Offsets, Client);
subscription_release(Ref, P, Offsets, Client, Generation)
  when is_integer(Generation) ->
    broker_subscription:release(Ref, P, Offsets, Client, Generation).

%% basic.qos prefetch counts unacked deliveries on the channel. NoAck
%% consumers are not limited (AMQP says prefetch applies only when acks are on).
room(_Channel, true, _St) ->
    32;room(Channel, false, St) ->
    Ch = ch(Channel, St),
    case Ch#ch.prefetch of
        0 -> 32;
        N -> max(0, N - maps:size(Ch#ch.deliveries) - length(Ch#ch.tx_acks))
    end.

pull_partition(Channel, Tag, Ref, Queue, Consumer, Max, P, Generation, St) ->
    {St0, Excluded} = claim_exclusions(Channel, Ref, P, Tag, Consumer, St),
    try subscription_claim(Ref, P, Max, St0#st.client_id, Generation, Excluded) of
        {ok, []} ->
            St0;
        {ok, Offsets} ->
            {Read, Missing} = read_offsets(P, Offsets),
            Expected = queue_filter(Queue, St),
            St1 = lists:foldl(
                    fun({O, Msg}, Acc) ->
                            case Msg#broker_message.destination =:= Expected andalso
                                 Msg#broker_message.tenant_id =:= St#st.tenant of
                                true ->
                                    deliver(Channel, Tag, Ref, Consumer, P, O, Msg,
                                            Generation, Acc);
                                false ->
                                    _ = try
                                        subscription_ack(Ref, P, O,
                                                         Acc#st.client_id,
                                                         Generation)
                                    catch
                                        _:_ -> ok
                                    end,
                                    Acc
                            end
                    end, St0, Read),
            case Missing of
                [] -> ok;
                _ -> _ = try
                    subscription_release(Ref, P, Missing,
                                         St1#st.client_id, Generation)
                catch
                    _:_ -> ok
                end
            end,
            St1;
        _ ->
            St0
    catch
        _:_ -> St0
    end.

claim_exclusions(Channel, Ref, P, Tag, #{no_local := NoLocal}, St) ->
    Key = {Channel, Ref, P, Tag},
    case NoLocal of
        true ->
            {St, maps:get(Key, St#st.no_local_excluded, #{})};
        false ->
            {St#st{no_local_excluded = maps:remove(Key, St#st.no_local_excluded)},
             #{}}
    end.

%% Ascending offset order, both lists: the claim comes back sorted, and the
%% deliver loop must not hand a 100-message backlog to the client backwards
%% (a latent pre-RQ-01 bug that only batches > 1 per round could expose).
read_offsets(P, Offsets) ->
    {Read, Missing} = lists:foldl(
                        fun(O, {Acc, Miss}) ->
                                try broker_queue:read_from(P, O, 1) of
                                    {ok, [{O, Msg}], _Next} ->
                                        {[{O, Msg} | Acc], Miss};
                                    _ -> {Acc, [O | Miss]}
                                catch
                                    _:_ -> {Acc, [O | Miss]}
                                end
                        end, {[], []}, lists:sort(Offsets)),
    {lists:reverse(Read), lists:reverse(Missing)}.

deliver(Channel, ConsumerTag, Ref, #{no_ack := NoAck, no_local := NoLocal},
        P, O, Msg, Generation, St) ->
    case NoLocal andalso published_here(Msg, St) of
        true ->
            _ = try
                subscription_release(Ref, P, [O], St#st.client_id, Generation)
            catch
                _:_ -> ok
            end,
            Key = {Channel, Ref, P, ConsumerTag},
            Excluded = maps:get(Key, St#st.no_local_excluded, #{}),
            St#st{no_local_excluded =
                       (St#st.no_local_excluded)#{Key => Excluded#{O => true}}};
        false ->
            Ch = ch(Channel, St),
            Tag = Ch#ch.next_tag,
            #{<<"amqp">> := #{<<"exchange">> := Exchange,
                              <<"routing_key">> := RK}} = Msg#broker_message.proto_meta,
            Redelivered = maps:is_key({P, O}, St#st.redelivered),
            DeliverArgs = <<(amqp_codec:encode_shortstr(ConsumerTag))/binary,
                            Tag:64, (bitval(Redelivered)):8,
                           (amqp_codec:encode_shortstr(Exchange))/binary,
                           (amqp_codec:encode_shortstr(RK))/binary>>,
            St1 = send_method(Channel, 60, 60, DeliverArgs, St),
            St2 = send_content(Channel, Msg#broker_message.payload,
                               props_of(Msg), St1),
            case NoAck of
                true ->
                    _ = try
                        subscription_ack(Ref, P, O, St2#st.client_id, Generation)
                    catch
                        _:_ -> ok
                    end,
                    put_ch(Channel, Ch#ch{next_tag = Tag + 1}, St2);
                false ->
                    Ch1 = Ch#ch{next_tag = Tag + 1,
                                deliveries = (Ch#ch.deliveries)#{
                                                Tag => {Ref, P, O, Generation}}},
                    put_ch(Channel, Ch1, St2)
            end
    end.

published_here(#broker_message{proto_meta = Meta}, #st{publisher = Publisher})
  when Publisher =/= undefined ->
    AMQP = maps:get(<<"amqp">>, Meta, #{}),
    maps:get(<<"publisher">>, AMQP, undefined) =:= Publisher;
published_here(_Msg, _St) ->
    false.

%% RQ-03: a message published over AMQP carries its original basic properties
%% in `proto_meta'; anything else falls back to the header map.
props_of(#broker_message{proto_meta = Meta} = Msg) ->
    case maps:get(<<"amqp_props">>, Meta, undefined) of
        P when is_map(P) -> P;
        _ -> headers_to_props(Msg#broker_message.headers)
    end.

queue_purge(Channel, Queue, NoWait, Generation, St) ->
    case acl_allowed(subscribe, queue_filter(Queue, St), St) of
        false ->
            broker_metrics:inc(authz_failures),
            logger:warning("amqp purge not authorized queue=~p "
                           "principal=~p", [Queue, St#st.principal]),
            channel_error(Channel, 403, <<"ACCESS_REFUSED">>, 50, 30, St);
        true ->
            Purge = fun() ->
                            case broker_subscription:ensure_queue(
                                   storage_queue(Queue, St), St#st.tenant) of
                                {ok, Ref} ->
                                    broker_subscription:purge_ready(
                                      Ref, queue_filter(Queue, St));
                                {error, _} = Error -> Error
                            end
                    end,
            case amqp_topo:queue_operation(Queue, St#st.tenant, self(),
                                           Generation, Purge, St#st.vhost) of
                {ok, Count} ->
                    {noreply, reply_ok(Channel, 50, 31, NoWait,
                                       <<Count:32>>, St)};
                {error, Reason} ->
                    queue_operation_error(Channel, 50, 30, Queue, Reason, St)
            end
    end.

%% RQ-09 (unblocked by RQ-01): claim one ready message off the queue. The
%% membership is queue-owned and retained; do not call leave here, because one
%% connection can have active consumers of the same queue on other channels.
basic_get(Channel, Queue, NoAck, ExpectedGeneration, St0) ->
    {St1, Existing} = queue_consumer(Queue, St0),
    case Existing of
        stale ->
            get_empty(Channel, St1);
        _ ->
            Join = fun() ->
                           case Existing of
                               {ok, Ref, Generation} ->
                                   case broker_subscription:generation(Ref) =:= Generation of
                                       true -> {ok, Ref, Generation};
                                       false -> {error, stale_queue}
                                   end;
                               none ->
                                   case broker_subscription:join_queue(
                                          storage_queue(Queue, St1), St1#st.tenant,
                                          St1#st.client_id) of
                                       {ok, Ref} ->
                                           Generation = broker_subscription:generation(Ref),
                                           {ok, Ref, Generation};
                                       {error, _} = Error -> Error
                                   end
                           end
                   end,
            case amqp_topo:queue_operation(Queue, St1#st.tenant, self(),
                                           ExpectedGeneration, Join,
                                           St1#st.vhost) of
                {ok, Ref, Generation} ->
                    get_scan(Channel, Ref, Queue, NoAck,
                             broker_queue:partition_ids(), Generation, St1);
                _ ->
                    get_empty(Channel, St1)
            end
    end.

get_scan(Channel, _Ref, _Queue, _NoAck, [], _Generation, St) ->
    %% Queue-owned membership persists even on an empty get; leaving here could
    %% detach another live consumer sharing this connection's queue identity.
    get_empty(Channel, St);
get_scan(Channel, Ref, Queue, NoAck, [P | Ps], Generation, St0) ->
    Client = St0#st.client_id,
    try subscription_claim(Ref, P, 1, Client, Generation) of
        {ok, [_ | _] = Offsets} ->
            {Read, Missing} = read_offsets(P, Offsets),
            _ = case Missing of
                    [] -> ok;
                    _ -> try subscription_release(Ref, P, Missing, Client,
                                                  Generation)
                        catch _:_ -> ok
                        end
                end,
            Expected = queue_filter(Queue, St0),
            case [{O, M} || {O, M} <- Read,
                            M#broker_message.destination =:= Expected andalso
                            M#broker_message.tenant_id =:= St0#st.tenant] of
                [{O, Msg} | _] ->
                    get_deliver(Channel, Ref, NoAck, P, O, Msg,
                                Generation, St0);
                [] ->
                    %% This claim named another destination in the shared
                    %% partition. ACK it on this queue's cursor so an empty get
                    %% makes progress, but never deliver or count it as ours.
                    lists:foreach(
                      fun({O, _M}) ->
                              _ = try subscription_ack(Ref, P, O, Client,
                                                       Generation)
                                  catch _:_ -> ok end
                      end, Read),
                    get_scan(Channel, Ref, Queue, NoAck, [P | Ps], Generation,
                             St0)
            end;
        _ ->
            get_scan(Channel, Ref, Queue, NoAck, Ps, Generation, St0)
    catch
        _:_ -> get_scan(Channel, Ref, Queue, NoAck, Ps, Generation, St0)
    end.

get_deliver(Channel, Ref, NoAck, P, O, Msg, Generation, St0) ->
    Ch = ch(Channel, St0),
    Tag = Ch#ch.next_tag,
    #{<<"amqp">> := #{<<"exchange">> := Exchange,
                      <<"routing_key">> := RK}} = Msg#broker_message.proto_meta,
    Redelivered = maps:is_key({P, O}, St0#st.redelivered),
    %% message-count 0: the ready count is not tracked per queue yet.
    GetOkArgs = <<Tag:64, (bitval(Redelivered)):8,
                  (amqp_codec:encode_shortstr(Exchange))/binary,
                  (amqp_codec:encode_shortstr(RK))/binary, 0:32>>,
    St1 = send_method(Channel, 60, 71, GetOkArgs, St0),
    St2 = send_content(Channel, Msg#broker_message.payload, props_of(Msg), St1),
    %% `NoAck' is `bitval/1''s output (0 | 1) -- the call site normalises it --
    %% so comparing against `true' here was dead: dialyzer proved it can never
    %% match, which is exactly the kind of half-normalised check that hides a
    %% real bug later.
    case NoAck =:= 1 of
        true ->
            %% In NoAck mode the broker trusts the client to have processed the
            %% message; if ack fails here the subscription cursor will not
            %% advance, leading to redelivery on reconnect. Log the gap.
            try subscription_ack(Ref, P, O, St2#st.client_id, Generation)
            catch Class:Reason ->
                logger:error("AMQP ack failed (NoAck mode) for client ~p "
                             "partition ~p offset ~p: ~p:~p (cursor will not "
                             "advance, redelivery likely)",
                             [St2#st.client_id, P, O, Class, Reason])
            end,
            put_ch(Channel, Ch#ch{next_tag = Tag + 1}, St2);
        _ ->
            put_ch(Channel, Ch#ch{next_tag = Tag + 1,
                                  deliveries =
                                      (Ch#ch.deliveries)#{
                                        Tag => {Ref, P, O, Generation}}},
                   St2)
    end.

get_empty(Channel, St) ->
    send_method(Channel, 60, 72, amqp_codec:encode_shortstr(<<>>), St).

%% RQ-10: recover requeues every unacked delivery of the channel and each
%% subsequent delivery of those positions is redelivered=1 (RQ-11). basic.get
%% deliveries resolve their transient membership too.
basic_recover(Channel, false, St) ->
    send_method(Channel, 60, 111, <<>>, St);
basic_recover(Channel, true, St0) ->
    Ch = ch(Channel, St0),
    {Held, Red} = lists:foldl(
            fun({T, {Ref, P, O, Generation}}, {Keep, Acc}) ->
                    Result = try
                                subscription_release(Ref, P, [O],
                                                     St0#st.client_id, Generation)
                            catch
                                _:_ -> {error, delivery_completion}
                            end,
                    case Result of
                        ok -> {Keep, Acc#{{P, O} => true}};
                        {error, {stale_generation, _}} ->
                            {Keep, Acc#{{P, O} => true}};
                        _ -> {[{T, {Ref, P, O, Generation}} | Keep], Acc}
                    end
            end, {[], St0#st.redelivered}, maps:to_list(Ch#ch.deliveries)),
    St1 = put_ch(Channel, Ch#ch{deliveries = maps:from_list(Held)},
                 St0#st{redelivered = Red}),
    send_method(Channel, 60, 111, <<>>, St1).

%% RQ-19: an ack/nack/reject for a delivery tag this channel never issued is
%% a PRECONDITION_FAILED channel error, not silent success (RabbitMQ).
ack_deliveries(Channel, Tag, Multiple, Mode, MethodId, St0) ->
    Ch = ch(Channel, St0),
    {Do, Keep, N} = maps:fold(
                      fun(T, D, {Yes, No, Count}) ->
                              case Multiple of
                                  true when T =< Tag -> {[{T, D} | Yes], No, Count + 1};
                                  false when T =:= Tag -> {[{T, D} | Yes], No, Count + 1};
                                  _ -> {Yes, No#{T => D}, Count}
                              end
                      end, {[], #{}, 0}, Ch#ch.deliveries),
    case N of
        0 ->
            send_channel_error(Channel, 406,
                               <<"PRECONDITION_FAILED - unknown delivery tag">>,
                               60, MethodId, St0);
        _ ->
            case Ch#ch.tx of
                true ->
                    Actions = [{T, Mode, Ref, P, O, Generation}
                               || {T, {Ref, P, O, Generation}} <- Do],
                    put_ch(Channel,
                           Ch#ch{deliveries = Keep,
                                 tx_acks = Ch#ch.tx_acks ++ Actions}, St0);
                false ->
                    {St1, Retained} =
                        lists:foldl(
                          fun({T, {Ref, P, O, Generation}}, {StAcc, Held}) ->
                                  case complete_delivery(
                                         Mode, Ref, P, O, StAcc#st.client_id,
                                         Generation, StAcc) of
                                      {ok, StAcc1} -> {StAcc1, Held};
                                      {error, StAcc1} ->
                                          {StAcc1,
                                           [{T, {Ref, P, O, Generation}} | Held]}
                                  end
                          end, {St0, []}, Do),
                    put_ch(Channel, Ch#ch{deliveries = maps:merge(Keep,
                                                                 maps:from_list(Retained))},
                           St1)
            end
    end.

complete_delivery(Mode, Ref, P, O, Client, Generation, St) ->
    Result = try
                case Mode of
                    ack -> subscription_ack(Ref, P, O, Client, Generation);
                    release -> subscription_release(Ref, P, [O], Client, Generation)
                end
              catch
                  _:_ -> {error, delivery_completion}
              end,
    case Result of
        ok ->
            {ok, case Mode of
                     release -> mark_redelivered(P, O, St);
                     ack -> St
                 end};
        {error, {stale_generation, _}} ->
            {ok, case Mode of
                     release -> mark_redelivered(P, O, St);
                     ack -> St
                 end};
        _ ->
            {error, St}
    end.

mark_redelivered(P, O, St) ->
    St#st{redelivered = (St#st.redelivered)#{{P, O} => true}}.

%%%_* Wire helpers ---------------------------------------------------------

%% S12-B (ADR-032 D7): the node-level gate, asked once, and the refusal that
%% follows it.
%%
%% AMQP 0-9-1 has no "server unavailable" reply code of its own; the closest
%% honest one is 541 `internal-error` -- the connection-level close that says
%% "do not retry this connection". The text says what actually happened, because
%% that is the only place an operator can see a capacity refusal (D7 keeps
%% rejected connections out of the metric set).
refuse_full(St) ->
    %% connection.close args are `reply-code:short, reply-text:shortstr,
    %% class-id:short, method-id:short' -- not a pair of shortstrs. A client
    %% decodes the first field as an integer, so getting this wrong would hand it
    %% a reply code of 0x0E49 instead of 541. (The authentication-failure path in
    %% `handle_method/5' predates this and is tracked separately as RQ-20.)
    Args = iolist_to_binary(
             [<<541:16>>,
              amqp_codec:encode_shortstr(<<"server is at connection capacity">>),
              <<0:16, 0:16>>]),
    _ = send_method(0, 10, 50, Args, St#st{phase = start}),
    {stop, normal, St#st{phase = start}}.

admit(#st{admission = Lease} = St) when Lease =/= undefined ->
    {ok, St};
admit(St) ->
    case broker_admission:try_acquire() of
        {rejected, Why} ->
            logger:warning("amqp: connection refused by admission gate: ~p",
                           [Why]),
            {error, St};
        Lease ->
            {ok, St#st{admission = Lease}}
    end.

send_tune(St) ->
    %% The third field is the heartbeat the server proposes (seconds). 0 means
    %% "no heartbeat"; a client may lower it in tune-ok but not raise it.
    Args = <<2047:16, ?FRAME_MAX:32, (server_heartbeat()):16>>,
    {noreply, send_method(0, 10, 30, Args, St)}.

server_heartbeat() ->
    application:get_env(broker_proto_amqp, heartbeat, ?DEFAULT_HEARTBEAT).

send_method(Channel, Class, Method, Args, St) ->
    send_frame(?FRAME_METHOD, Channel, amqp_codec:encode_method(Class, Method, Args), St).

send_content(Channel, Body, Props, St) ->
    Header = amqp_codec:encode_content_header(byte_size(Body), Props),
    St1 = send_frame(?FRAME_HEADER, Channel, Header, St),
    send_body_frames(Channel, Body, St1).

send_body_frames(_Channel, <<>>, St) ->
    St;
send_body_frames(Channel, Body, St) ->
    Max = max(1, St#st.frame_max - 8),
    case byte_size(Body) =< Max of
        true ->
            send_frame(?FRAME_BODY, Channel, Body, St);
        false ->
            <<Chunk:Max/binary, Rest/binary>> = Body,
            St1 = send_frame(?FRAME_BODY, Channel, Chunk, St),
            send_body_frames(Channel, Rest, St1)
    end.

send_frame(Type, Channel, Payload, #st{socket = undefined} = St) ->
    _ = {Type, Channel, Payload},
    St;
send_frame(Type, Channel, Payload, #st{transport = T, socket = S} = St) ->
    _ = T:send(S, amqp_codec:encode_frame(Type, Channel, Payload)),
    St.

set_active(#st{transport = T, socket = S}) ->
    T:setopts(S, [{active, once}]).

%% Channel-level exception: close just this channel (§2.3.7 soft errors).
send_channel_error(Channel, Code, Text, Class, Method, St) ->
    Args = <<Code:16, (amqp_codec:encode_shortstr(Text))/binary,
             Class:16, Method:16>>,
    close_channel(Channel, send_method(Channel, 20, 40, Args, St)).

channel_error(Channel, Code, Text, Class, Method, St) ->
    {noreply, send_channel_error(Channel, Code, Text, Class, Method, St)}.

%% Connection-level exception: close the whole connection (§2.3.8 hard
%% errors). RQ-20: reply-code is a SHORT, followed by shortstr + class-id +
%% method-id -- the old build wrote the code through encode_shortstr.
connection_error(Code, Text, Class, Method, St) ->
    Args = <<Code:16, (amqp_codec:encode_shortstr(Text))/binary,
             Class:16, Method:16>>,
    _ = send_method(0, 10, 50, Args, St),
    {stop, normal, St}.

%%%_* State helpers --------------------------------------------------------

ch(Channel, St) ->
    maps:get(Channel, St#st.channels, #ch{}).

put_ch(Channel, Ch, St) ->
    St#st{channels = (St#st.channels)#{Channel => Ch}}.

drop_channel(Channel, St) ->
    Remaining = maps:filter(fun(Key, _) -> element(1, Key) =/= Channel end,
                            St#st.no_local_excluded),
    St#st{channels = maps:remove(Channel, St#st.channels),
          no_local_excluded = Remaining}.

%% @doc Retire one channel: return the messages it never acked to the pool, then
%% forget its consumer registrations. A channel nobody will ack is a dead
%% lease, and leaving the claims behind would pin the group's `low' and make
%% every other member of the queue redeliver nothing.
close_channel(Channel, St) ->
    case maps:find(Channel, St#st.channels) of
        {ok, #ch{deliveries = Deliveries, consumers = Consumers,
                 tx_acks = TxAcks}} ->
            Claims = [{Ref, P, O, Generation}
                      || {_T, {Ref, P, O, Generation}} <- maps:to_list(Deliveries)]
                     ++ [{Ref, P, O, Generation}
                         || {_T, _Mode, Ref, P, O, Generation} <- TxAcks],
            Released = lists:foldl(
                    fun({Ref, P, O, Generation}, Acc) ->
                            _ = try
                                subscription_release(Ref, P, [O],
                                                     Acc#st.client_id, Generation)
                            catch
                                _:_ -> ok
                            end,
                            %% Same bookkeeping as a nack-with-requeue: the next
                            %% delivery of this position on this connection is
                            %% redelivered=1 (RQ-11).
                            mark_redelivered(P, O, Acc)
                    end, St, Claims),
            St1 = drop_channel(Channel, Released),
            Remaining = lists:usort([Ref || {_C, _T, #{ref := Ref}}
                                           <- all_consumers(St1)]),
            lists:foreach(
              fun({_T, #{ref := Ref}}) ->
                      case lists:member(Ref, Remaining) of
                          true -> ok;
                          false ->
                              _ = try
                                  broker_subscription:leave(Ref, St1#st.client_id)
                              catch
                                  _:_ -> ok
                              end
                      end
              end, maps:to_list(Consumers)),
            lists:foreach(fun(Tag) ->
                                  ok = amqp_topo:unregister_consumer(self(), Channel, Tag)
                          end, maps:keys(Consumers)),
            St1;
        error ->
            St
    end.

cancel_queue_consumers(Queue, St) ->
    maps:fold(
      fun(Channel, #ch{consumers = Consumers}, Acc) ->
              maps:fold(
                fun(Tag, #{queue := Q, generation := Generation}, ChAcc) when Q =:= Queue ->
                        Args = <<(amqp_codec:encode_shortstr(Tag))/binary, 0:8>>,
                        Ch1 = ch(Channel, ChAcc),
                        ChAcc1 = clear_no_local(Channel, Tag,
                                                ChAcc#st{deleted_refs =
                                                             (ChAcc#st.deleted_refs)#{Q => Generation}}),
                        put_ch(Channel, Ch1#ch{consumers = maps:remove(Tag,
                                                                        Consumers)},
                               send_method(Channel, 60, 30, Args, ChAcc1));
                   (_Tag, _Consumer, ChAcc) -> ChAcc
                end, Acc, Consumers)
      end, St, St#st.channels).

-ifdef(TEST).
purge_with_generation_for_test(Queue, Generation, Tenant) ->
    St = #st{client_id = <<"ct.stale-purge">>, tenant = Tenant,
              channels = #{1 => #ch{}}},
    {noreply, _} = queue_purge(1, Queue, false, Generation, St),
    ok.

get_with_generation_for_test(Queue, Generation, Tenant, ClientId) ->
    St = #st{client_id = ClientId, tenant = Tenant,
              channels = #{1 => #ch{}}},
    _ = basic_get(1, Queue, true, Generation, St),
    ok.
-endif.

ensure_client(#st{client_id = undefined} = St) ->
    ClientId = <<"amqp-", (integer_to_binary(erlang:unique_integer([positive])))/binary>>,
    {ok, _Prev} = broker_subscription:attach(ClientId, self(), false),
    St#st{client_id = ClientId, publisher = make_ref()};
ensure_client(St) ->
    St.

storage_queue(Queue, #st{vhost = VHost}) ->
    amqp_topo:storage_queue(Queue, VHost).

queue_filter(Queue, St) ->
    <<"amqp/", (storage_queue(Queue, St))/binary>>.

queue_access_generation(Queue, #st{tenant = Tenant, vhost = VHost}) ->
    case amqp_topo:queue_info(Queue, VHost) of
        {ok, #{tenant_id := Tenant, generation := Generation} = Info} ->
            case queue_owned_info(Info) of
                true -> {ok, Generation};
                false -> {error, exclusive_queue}
            end;
        {ok, #{tenant_id := Existing}} ->
            {error, {tenant_conflict, Existing}};
        {error, not_found} ->
            {error, no_queue}
    end.

queue_owned_info(#{exclusive := true, owner := Owner}) ->
    Owner =:= self();
queue_owned_info(_Info) ->
    true.

queue_owned(Queue, St) ->
    case queue_access_generation(Queue, St) of
        {ok, _Generation} -> true;
        {error, _Reason} -> false
    end.

queue_operation_error(Channel, Class, Method, Queue, Reason, St) ->
    case Reason of
        no_queue ->
            channel_error(Channel, 404, <<"NOT_FOUND - no queue">>, Class, Method, St);
        stale_queue ->
            channel_error(Channel, 404, <<"NOT_FOUND - queue changed">>, Class, Method, St);
        exclusive_queue ->
            queue_access_denied(Channel, Class, Method, Queue, St);
        {tenant_conflict, _} ->
            queue_access_denied(Channel, Class, Method, Queue, St);
        queue_not_empty ->
            channel_error(Channel, 406,
                          <<"PRECONDITION_FAILED - queue not empty">>, Class, Method, St);
        _ ->
            channel_error(Channel, 406, reason(Reason), Class, Method, St)
    end.

queue_ready(Queue, St) ->
    Ref = broker_subscription:queue_ref(storage_queue(Queue, St), St#st.tenant),
    broker_subscription:ready_count(Ref, queue_filter(Queue, St)).

queue_access_denied(Channel, Class, Method, Queue, St) ->
    broker_metrics:inc(authz_failures),
    logger:warning("amqp queue access denied queue=~p principal=~p tenant=~p",
                   [Queue, St#st.principal, St#st.tenant]),
    channel_error(Channel, 403, <<"ACCESS_REFUSED">>, Class, Method, St).

declare_queue(Channel, Queue0, Durable, Exclusive, Auto, NoWait, St, Passive) ->
    case amqp_topo:queue_name_allowed(Queue0, St#st.vhost) of
        false ->
            channel_error(Channel, 406, <<"PRECONDITION_FAILED - reserved queue namespace">>,
                          50, 10, St);
        true ->
            Backend = fun(Queue) ->
                              case broker_subscription:ensure_queue(
                                     storage_queue(Queue, St), St#st.tenant) of
                                  {ok, Ref} ->
                                      broker_subscription:ready_count(
                                        Ref, queue_filter(Queue, St));
                                  {error, _} = Error -> Error
                              end
                      end,
            case amqp_topo:declare_queue_guarded(Queue0, Durable, Exclusive, Auto,
                                                 St#st.tenant, self(), Passive, Backend,
                                                 St#st.vhost) of
                {ok, Queue, Ready, Count} ->
                    ReplyArgs = <<(amqp_codec:encode_shortstr(Queue))/binary,
                                  Ready:32, Count:32>>,
                    ReplySt = case Passive of
                                  true -> St;
                                  false -> St#st{deleted_refs =
                                                      maps:remove(Queue, St#st.deleted_refs)}
                              end,
                    {noreply, reply_ok(Channel, 50, 11, NoWait, ReplyArgs, ReplySt)};
                {error, exclusive_queue} ->
                    queue_access_denied(Channel, 50, 10, Queue0, St);
                {error, {tenant_conflict, _}} ->
                    queue_access_denied(Channel, 50, 10, Queue0, St);
                {error, no_queue} ->
                    channel_error(Channel, 404, <<"NOT_FOUND - no queue">>, 50, 10, St);
                {error, Reason} ->
                    channel_error(Channel, 406, reason(Reason), 50, 10, St)
            end
    end.

subscribe_queue(Channel, Queue, Tag, NoLocal, NoAck, Exclusive, NoWait, St) ->
    Filter = queue_filter(Queue, St),
    case acl_allowed(subscribe, Filter, St) of
        false ->
            broker_metrics:inc(authz_failures),
            logger:warning("amqp subscribe not authorized queue=~p principal=~p",
                           [Queue, St#st.principal]),
            channel_error(Channel, 403,
                          <<"ACCESS_REFUSED - subscribe not authorized">>,
                          60, 20, St);
        true ->
            Registration = erlang:unique_integer([positive]),
            case amqp_topo:register_consumer(Queue, self(), Channel, Tag, Exclusive,
                                             St#st.tenant, Registration,
                                             St#st.vhost) of
                ok ->
                    case broker_subscription:join_queue(
                           storage_queue(Queue, St), St#st.tenant,
                           St#st.client_id) of
                        {ok, Ref} ->
                            Generation = broker_subscription:generation(Ref),
                            case amqp_topo:consumer_info(self(), Channel, Tag) of
                                {ok, #{queue := Queue,
                                       registration := Registration}} ->
                                    Consumer = #{ref => Ref, queue => Queue,
                                                no_ack => NoAck, no_local => NoLocal,
                                                generation => Generation,
                                                registration => Registration},
                                    Ch = ch(Channel, St),
                                    Ch1 = Ch#ch{consumers = (Ch#ch.consumers)#{Tag => Consumer}},
                                    St1 = put_ch(Channel, Ch1,
                                                 St#st{deleted_refs = maps:remove(Queue,
                                                                                  St#st.deleted_refs)}),
                                    St2 = reply_ok(Channel, 60, 21, NoWait,
                                                   amqp_codec:encode_shortstr(Tag), St1),
                                    {noreply, arm_tick(pull_all(St2))};
                                _ ->
                                    _ = try broker_subscription:leave(Ref, St#st.client_id)
                                        catch _:_ -> ok end,
                                    channel_error(Channel, 404,
                                                  <<"NOT_FOUND - queue deleted during consume">>,
                                                  60, 20, St)
                            end;
                        {error, Reason} ->
                            ok = amqp_topo:unregister_consumer(self(), Channel, Tag),
                            channel_error(Channel, 406, reason(Reason), 60, 20, St)
                    end;
                {error, in_use} ->
                    channel_error(Channel, 403, <<"ACCESS_REFUSED - exclusive consumer">>,
                                  60, 20, St);
                {error, exclusive_queue} ->
                    queue_access_denied(Channel, 60, 20, Queue, St);
                {error, {tenant_conflict, _}} ->
                    queue_access_denied(Channel, 60, 20, Queue, St);
                {error, Reason} ->
                    channel_error(Channel, 406, reason(Reason), 60, 20, St)
            end
    end.

%% ACL decision for an AMQP publish/subscribe, same shape as the other
%% protocols' gate: authorize/2 with the connection principal and tenant, and
%% the `/`-normalised destination (here `amqp/<queue>', already the routing key
%% and the form messages are stored and fetched under). An anonymous connection
%% (principal undefined) is out of the ACL under `allow' and rule-list postures
%% and refused only under `deny', identical to NATS/Kafka/Pulsar/CoAP, so the
%% default `allow' posture does not break anonymous traffic.
acl_allowed(Action, Destination, #st{principal = Principal,
                                     tenant = Tenant}) ->
    broker_security:authorize(
      Principal,
      #{action => Action, tenant_id => Tenant, destination => Destination})
        =:= allow.

arm_tick(#st{} = St) ->
    case St#st.tick of
        undefined -> St#st{tick = erlang:send_after(tick_ms(), self(), pull_tick)};
        _ -> St
    end.

tick_ms() ->
    application:get_env(broker_proto_amqp, poll_ms, ?DEFAULT_TICK).

message_id() ->
    base64:encode(crypto:strong_rand_bytes(12)).

reason(Reason) when is_binary(Reason) -> Reason;
reason(Reason) -> iolist_to_binary(io_lib:format("~p", [Reason])).

%% A wire bit as an integer. Every call site passes what `get_bits/2' (or a
%% boolean expression) produces, so the contract is boolean-only; an integer
%% inlet would be a bug at the call site, not something to paper over here.
bitval(true) -> 1;
bitval(false) -> 0.

cleanup(#st{} = St) ->
    cancel_tick(St),
    _ = cancel_hb_timer(St),
    %% MQ-17 #10: drop this session from the revocation index on every ending.
    %% Total, so the pre-auth paths (`principal = undefined') are a no-op.
    _ = broker_revocation:unregister_session(St#st.principal, self()),
    lists:foreach(
      fun({Channel, #ch{} = Ch}) ->
              lists:foreach(
                fun({_T, {Ref, P, O, Generation}}) ->
                        _ = try
                            subscription_release(Ref, P, [O],
                                                 St#st.client_id, Generation)
                        catch
                            _:_ -> ok
                        end
                end, maps:to_list(Ch#ch.deliveries)),
              lists:foreach(
                fun({_T, _Mode, Ref, P, O, Generation}) ->
                        _ = try
                                subscription_release(Ref, P, [O],
                                                     St#st.client_id, Generation)
                        catch
                            _:_ -> ok
                        end
                end, Ch#ch.tx_acks),
              lists:foreach(
                fun({_T, #{ref := Ref}}) ->
                        _ = try
                            broker_subscription:leave(Ref, St#st.client_id)
                        catch
                            _:_ -> ok
                        end
                end, maps:to_list(Ch#ch.consumers)),
              _ = Channel
      end, maps:to_list(St#st.channels)),
    case St#st.client_id of
        undefined -> ok;
        ClientId -> _ = try broker_subscription:detach(ClientId, self()) catch _:_ -> ok end, ok
    end,
    _ = try amqp_topo:unregister_connection(self()) catch _:_ -> ok end,
    ok.

arm_heartbeat(#st{heartbeat = 0} = St) ->
    %% Heartbeats disabled: no watchdog, nothing to do on inbound data.
    St;
arm_heartbeat(#st{heartbeat = Hb} = St) ->
    _ = cancel_hb_timer(St),
    St#st{hb_ref = erlang:send_after(Hb, self(), heartbeat_tick),
          hb_misses = 0}.

%% §4.2.7 watchdog. The timer fires every `heartbeat' ms, but ONLY inbound
%% traffic restarts it (see `on_data/2'). So a tick means "we have heard nothing
%% from the peer for a full interval":
%%   * first silent tick  -> answer with a heartbeat frame, remember the miss;
%%   * second silent tick -> 2*Hb of silence: the peer is gone, stop normal.
hb_tick(#st{heartbeat = _Hb, hb_misses = N} = St) when N >= 1 ->
    {stop, normal, St};
hb_tick(#st{heartbeat = _Hb, hb_misses = 0, socket = undefined} = St) ->
    %% Socket already gone (the tcp_closed handler will reap); don't touch it.
    {noreply, St};
hb_tick(#st{heartbeat = Hb} = St) ->
    %% First silent interval: send a heartbeat and re-arm WITHOUT clearing the
    %% miss, so the next tick still has the evidence of this one.
    _ = send_frame(?FRAME_HEARTBEAT, 0, <<>>, St),
    {noreply, St#st{hb_ref = erlang:send_after(Hb, self(), heartbeat_tick),
                    hb_misses = 1}}.

%% Cancel the watchdog timer, returning the state untouched so callers can thread
%% it (unlike a bare `cancel_timer/1', whose `ok' would poison a record update).
cancel_hb_timer(#st{hb_ref = undefined}) -> ok;
cancel_hb_timer(#st{hb_ref = Ref}) -> _ = erlang:cancel_timer(Ref), ok.

cancel_tick(#st{tick = undefined}) -> ok;
cancel_tick(#st{tick = Ref}) -> _ = erlang:cancel_timer(Ref), ok.
