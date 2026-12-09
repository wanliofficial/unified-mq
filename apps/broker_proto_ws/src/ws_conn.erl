%% @doc WebSocket connection process: RFC 6455 handshake + the broker's own
%% JSON/binary message API (S5, README §11.1).
%%
%% One process per connection, started by ranch as the protocol process. The
%% application protocol is deliberately small and documented in
%% `docs/protocol-compatibility.md` §6:
%%
%%   * a **text frame** carries one JSON object with an `op' field;
%%   * a **binary frame** carries `<<Op:8, HeaderLen:32, Header/binary,
%%     Payload/binary>>' where `Header' is the same JSON object and `Payload'
%%     is the raw message body.
%%
%% Operations: `connect', `subscribe', `unsubscribe', `publish', `ack',
%% `ping', `disconnect'. Every message is stored with `fsync' and routed
%% through the same `broker_router'/`broker_queue'/`broker_subscription'
%% facades as MQTT; no protocol-specific storage path exists.
-module(ws_conn).

-behaviour(gen_server).

-export([start_link/3]).

-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2,
         code_change/3]).

-include_lib("broker_core/include/broker_message.hrl").
-include_lib("broker_router/include/broker_router.hrl").


-record(st, {
    ref :: term(),
    transport :: module() | undefined,
    socket :: term() | undefined,
    buffer = <<>> :: binary(),
    handshake = pending :: pending | done,
    client_id :: binary() | undefined,
    tenant = <<"t0">> :: binary(),
    principal = undefined :: binary() | undefined,
    clean = true :: boolean(),
    subs = #{} :: #{term() => #{filter := binary(), qos := 0..2}},
    pending = #{} :: #{pos_integer() => #{refs := [term()], partition := integer(),
                                          offset := integer()}},
    next_delivery = 1 :: pos_integer(),
    seen = #{} :: map(),
    frag = undefined :: undefined | {0..2, [binary()]},
    closing = false :: boolean(),
    %% S12-B (ADR-032 D7): whether this connection holds a row in
    %% `connections_current'. Metrics may be off, in which case nothing was
    %% added and `connection_closed/1' must not subtract.
    counted = false :: boolean(),
    %% S12-B: the node-level admission lease, taken at the WebSocket upgrade
    %% (the first moment this socket asks to be a *connection* rather than a
    %% byte stream) and handed back in `terminate/2'.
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
    %% S12-B (ADR-032 D7): give the admission slot back. An upgrade that was
    %% refused never took one, so the lease is `undefined' and this is a no-op.
    ok = broker_admission:release(St#st.admission),
    cleanup(St),
    ok.

%%%_* gen_server -----------------------------------------------------------

handle_call(_Req, _From, St) ->
    {reply, {error, unsupported}, St}.

handle_cast(_Msg, St) ->
    {noreply, St}.

%% ranch sends this after `controlling_process' has moved the socket to us.
%%
%% For TLS it is also the call that completes the TLS handshake: ranch only does
%% `transport_accept', so skipping it leaves an sslsocket that rejects
%% `ssl:setopts/2' with `notsup_on_transport_accept_socket' -- which is exactly
%% what happened before S8-B (wss was advertised by the listener spec and never
%% worked). `ranch_tcp:handshake/2' is the no-op that returns the socket, so one
%% call covers both.
handle_info({handshake, _Ref, Transport, Socket, Timeout}, #st{handshake = pending} = St) ->
    case Transport:handshake(Socket, Timeout) of
        {ok, HSock} ->
            St1 = St#st{transport = Transport, socket = HSock},
            case set_active(St1) of
                ok -> {noreply, St1};
                {error, Reason} -> {stop, {socket_error, Reason}, St1}
            end;
        {error, Reason} ->
            {stop, {tls_handshake_failed, Reason}, St#st{socket = Socket}}
    end;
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
handle_info({broker_deliver, ClientId, _MaxQoS, Refs, {P, O, Msg}},
            #st{client_id = ClientId} = St) ->
    {noreply, deliver_refs(Refs, P, O, Msg, St)};
handle_info({ws_takeover, _NewPid}, St) ->
    _ = send_close(1000, <<"session taken over">>, St),
    {stop, normal, St};
handle_info(broker_revocation_evict, St) ->
    %% MQ-17 #10: a revocation names this session's principal. Close the way a
    %% normal closure does, then stop.
    _ = send_close(1000, <<"session revoked">>, St),
    {stop, normal, St#st{closing = true}};
handle_info(_Other, St) ->
    {noreply, St}.

code_change(_OldVsn, St, _Extra) ->
    {ok, St}.

%%%_* Handshake ------------------------------------------------------------

on_data(Data, #st{} = St) ->
    Result =
        case St#st.handshake of
            pending ->
                Buffer = <<(St#st.buffer)/binary, Data/binary>>,
                case byte_size(Buffer) > ws_handshake:max_handshake() of
                    true ->
                        _ = raw_send(<<"HTTP/1.1 431 Request Header Fields Too Large\r\n"
                                       "Connection: close\r\n\r\n">>, St),
                        {stop, normal, St};
                    false ->
                        handshake(Buffer, St)
                end;
            done ->
                parse_frames(<<(St#st.buffer)/binary, Data/binary>>, St)
        end,
    %% `{active, once}' has to be re-armed after every delivery, including the
    %% handshake burst; forgetting it makes the next client frame look like a
    %% silent close.
    case Result of
        {noreply, St1} -> rearm(St1);
        Other -> Other
    end.

rearm(St) ->
    case set_active(St) of
        ok -> {noreply, St};
        {error, Reason} -> {stop, {socket_error, Reason}, St}
    end.

handshake(Buffer, St) ->
    case binary:split(Buffer, <<"\r\n\r\n">>) of
        [Head, Rest] ->
            %% S12-B (ADR-032 D7): the upgrade is where a raw socket becomes a
            %% WebSocket connection, so it is where the node-level gate is asked.
            %% `ws_handshake:accept/1' is the only place that writes the 101, so
            %% a refusal sent from here is guaranteed to precede it -- the client
            %% sees a 503 instead of a stream it does not know how to parse.
            case admit(St) of
                {ok, St0} ->
                    case ws_handshake:accept(Head) of
                        {ok, Response} ->
                            _ = raw_send(Response, St0),
                            St1 = St0#st{handshake = done, buffer = <<>>},
                            parse_frames(Rest, St1);
                        {error, Status} ->
                            _ = raw_send(Status, St0),
                            {stop, normal, St0}
                    end;
                {error, St0} ->
                    _ = raw_send(busy_response(), St0),
                    {stop, normal, St0}
            end;
        _ ->
            {noreply, St#st{buffer = Buffer}}
    end.

%% S12-B: the gate's refusal, in HTTP's vocabulary. 503 is the honest answer --
%% the server is up but not taking work -- and `Retry-After' keeps a client from
%% spinning against a full node.
busy_response() ->
    <<"HTTP/1.1 503 Service Unavailable\r\n"
      "Retry-After: 5\r\n"
      "Content-Length: 0\r\n"
      "Connection: close\r\n\r\n">>.

admit(#st{admission = Lease} = St) when Lease =/= undefined ->
    {ok, St};
admit(St) ->
    case broker_admission:try_acquire() of
        {rejected, Why} ->
            logger:warning("ws: connection refused by admission gate: ~p", [Why]),
            {error, St};
        Lease ->
            {ok, St#st{admission = Lease}}
    end.

%%%_* Frame loop -----------------------------------------------------------

parse_frames(Buffer, St) ->
    Max = max_frame_bytes(),
    case ws_frame:decode(Buffer, Max) of
        {ok, Frame, Rest} ->
            case handle_frame(Frame, St) of
                {noreply, St1} -> parse_frames(Rest, St1);
                {stop, Reason, St1} -> {stop, Reason, St1}
            end;
        {more, _Need} ->
            {noreply, St#st{buffer = Buffer}};
        {error, Reason} ->
            _ = send_close(1002, reason_bin(Reason), St),
            {stop, {frame_error, Reason}, St}
    end.

handle_frame(#{opcode := 8, payload := Payload}, St) ->
    Code = ws_frame:close_code(Payload),
    _ = send_close(Code, <<>>, St),
    {stop, normal, St#st{closing = true}};
handle_frame(#{opcode := 9, payload := Payload}, St) ->
    {noreply, send_frame(10, Payload, St)};
handle_frame(#{opcode := 10, payload := _Pong}, St) ->
    {noreply, St};
handle_frame(#{fin := false, opcode := Op, payload := Payload}, St) when Op =:= 1; Op =:= 2 ->
    {noreply, St#st{frag = {Op, [Payload]}}};
handle_frame(#{fin := false, opcode := 0, payload := Payload}, #st{frag = {Op, Acc}} = St) ->
    {noreply, St#st{frag = {Op, [Payload | Acc]}}};
handle_frame(#{fin := true, opcode := 0, payload := Payload}, #st{frag = {Op, Acc}} = St) ->
    handle_message(Op, iolist_to_binary(lists:reverse([Payload | Acc])), St#st{frag = undefined});
handle_frame(#{fin := true, opcode := Op, payload := Payload}, St) when Op =:= 1; Op =:= 2 ->
    handle_message(Op, Payload, St);
handle_frame(#{opcode := Op}, St) ->
    _ = send_close(1002, <<"unexpected opcode">>, St),
    {stop, {unexpected_opcode, Op}, St}.

handle_message(1, Payload, St) ->
    handle_json(Payload, St);
handle_message(2, <<Op:8, HLen:32, Header:HLen/binary, Body/binary>>, St) ->
    case decode_json(Header) of
        {ok, Map} -> handle_op(op_name(Op), Map#{<<"payload_raw">> => Body}, St);
        {error, _} -> {noreply, send_error(<<"bad_header">>, <<"binary header is not JSON">>, St)}
    end;
handle_message(2, _Bad, St) ->
    {noreply, send_error(<<"bad_frame">>, <<"binary frame needs op, header length, header", 
                         " and payload">>, St)}.

handle_json(Payload, St) ->
    case decode_json(Payload) of
        {ok, #{<<"op">> := Op} = Map} ->
            handle_op(op_name(Op), Map, St);
        {ok, _} ->
            {noreply, send_error(<<"bad_request">>, <<"missing op">>, St)};
        {error, Reason} ->
            {noreply, send_error(<<"bad_json">>, reason_bin(Reason), St)}
    end.

op_name(<<"connect">>) -> connect;
op_name(<<"subscribe">>) -> subscribe;
op_name(<<"unsubscribe">>) -> unsubscribe;
op_name(<<"publish">>) -> publish;
op_name(<<"ack">>) -> ack;
op_name(<<"ping">>) -> ping;
op_name(<<"disconnect">>) -> disconnect;
op_name(1) -> publish;
op_name(2) -> ack;
op_name(Other) -> {unknown, Other}.

handle_op(connect, Map, St) -> do_connect(Map, St);
handle_op(subscribe, Map, St) -> do_subscribe(Map, St);
handle_op(unsubscribe, Map, St) -> do_unsubscribe(Map, St);
handle_op(publish, Map, St) -> do_publish(Map, St);
handle_op(ack, Map, St) -> do_ack(Map, St);
handle_op(ping, _Map, St) -> {noreply, send_json(#{<<"op">> => <<"pong">>}, St)};
handle_op(disconnect, _Map, St) ->
    _ = send_close(1000, <<"normal closure">>, St),
    {stop, normal, St#st{closing = true}};
handle_op({unknown, Op}, _Map, St) ->
    {noreply, send_error(<<"unknown_op">>, reason_bin(Op), St)}.

%%%_* Operations -----------------------------------------------------------

do_connect(Map, #st{client_id = Existing} = St) when Existing =/= undefined ->
    _ = Map,
    {noreply, send_error(<<"already_connected">>, <<"one connect per connection">>, St)};
do_connect(Map, St) ->
    case maps:get(<<"client_id">>, Map, undefined) of
        <<>> ->
            {noreply, send_error(<<"bad_request">>, <<"client_id is required">>, St)};
        undefined ->
            {noreply, send_error(<<"bad_request">>, <<"client_id is required">>, St)};
        ClientId when is_binary(ClientId) ->
            %% The credential, when present, resolves against the shared
            %% broker_security identity table (S7) -- the same table MQTT
            %% uses.  The client may NOT name its own tenant: the tenant
            %% comes from the matched user record, or from the deployment
            %% default for an anonymous connection.
            case authenticate(Map) of
                {ok, Identity} ->
                    Tenant = maps:get(tenant_id, Identity),
                    Principal = maps:get(principal, Identity),
                    Clean = maps:get(<<"clean_start">>, Map, true),
                    Persist = Clean =:= false,
                    Present = case {Clean, broker_subscription:session(ClientId)} of
                                  {false, {ok, _}} -> true;
                                  _ -> false
                              end,
                    %% `broker_subscription:attach/3' returns `{ok, PrevPid}'
                    %% (its contract has no error branch); a failed takeover
                    %% is a bookkeeping concern, never a reason to reject the
                    %% connect.
                    {ok, Prev} = broker_subscription:attach(ClientId, self(), Persist),
                    maybe_takeover(Prev),
                    Subs = case Persist of
                               true -> session_subs(ClientId);
                               false -> #{}
                           end,
                    St1 = St#st{client_id = ClientId, tenant = Tenant,
                                principal = Principal,
                                clean = Clean, subs = Subs},
                    %% MQ-17 #10: index this live session so a revocation can
                    %% evict it, then re-check to close the revoke-vs-register
                    %% race window.
                    ok = broker_revocation:register_session(St1#st.principal, self()),
                    case broker_security:revoked(St1#st.principal) of
                        true ->
                            _ = send_close(1000, <<"session revoked">>, St1),
                            {stop, normal, St1#st{closing = true}};
                        false ->
                            %% CONNACK first: catch-up replays offline messages,
                            %% and a client must know its session was accepted
                            %% before the first delivery arrives.
                            St2 = send_json(#{<<"op">> => <<"connack">>,
                                              <<"session_present">> => Present,
                                              <<"protocol">> => <<"unifiedmq-ws/1">>}, St1),
                            {noreply, catch_up(St2)}
                    end;
                {error, Reason} ->
                    {noreply, send_error(<<"unauthorized">>, Reason, St)}
            end
    end.

%% @doc Resolve the connect frame's credential against the shared identity
%% table.  `username'/`password' is the user/password shape; `token' is the
%% bearer shape (the same one Pulsar uses).  With no credential at all the
%% connection is anonymous unless the deployment requires one.
authenticate(Map) ->
    case {maps:get(<<"username">>, Map, undefined),
          maps:get(<<"password">>, Map, undefined),
          maps:get(<<"token">>, Map, undefined)} of
        {undefined, undefined, undefined} ->
            case broker_security:auth_required(<<"ws">>) of
                true -> {error, <<"authentication required">>};
                false -> {ok, anonymous_identity()}
            end;
        {Username, Password, _} when is_binary(Username), is_binary(Password) ->
            finish(broker_security:authenticate_conn({user_pass, Username, Password}));
        {_Username, _Password, Token} when is_binary(Token) ->
            finish(broker_security:authenticate_conn({token, Token}));
        _ ->
            {error, <<"malformed credentials">>}
    end.

finish({ok, Identity}) -> {ok, Identity};
finish({error, _}) -> {error, <<"bad_username_or_password">>}.

anonymous_identity() ->
    #{principal => undefined, tenant_id => broker_security:default_tenant()}.

%% The tenant a subscription is registered under.
%%
%% `broker_subscription:subscribe/3' registers `<<"*">>' ("visible to every
%% tenant", the pre-S6 legacy form) and would let an authenticated principal
%% receive messages published by *other* tenants to the same destination --
%% the data-layer half of tenant isolation (docs/security.md §3) never ran.
%% An authenticated connection therefore registers under its own tenant. An
%% anonymous connection has no identity to isolate by, so it keeps the legacy
%% wildcard: turning that into a tenant would silently drop every
%% cross-protocol flow where the publisher is anonymous.
sub_tenant(#st{principal = undefined}) ->
    <<"*">>;
sub_tenant(#st{tenant = Tenant}) ->
    Tenant.

%% ACL gate on a publish, mirroring `acl_subscribe_allowed/2' for the read side.
%% The destination is the client-addressed destination the message is stored
%% under -- no per-protocol prefix, because WS is the project-defined protocol
%% and its destinations are raw (like MQTT topic filters), so an ACL rule is
%% written against the same string the client sees. The tenant is the
%% connection's own. An anonymous connection (principal `undefined') is out of
%% the ACL under the `allow'/rule-list postures and refused only under the
%% `deny' posture, identical to NATS/MQTT and plaintext CoAP: a datagram-style
%% channel cannot be used to dodge the deny-by-default posture by switching
%% protocol.
acl_publish_allowed(Destination, #st{principal = Principal, tenant = Tenant}) ->
    broker_security:authorize(
      Principal,
      #{action => publish, tenant_id => Tenant,
        destination => Destination}) =:= allow.

%% ACL gate on a subscription, mirroring `acl_publish_allowed/2'. The
%% destination is the client-addressed filter (raw, like MQTT topic filters).
acl_subscribe_allowed(Filter, #st{principal = Principal, tenant = Tenant}) ->
    broker_security:authorize(
      Principal,
      #{action => subscribe, tenant_id => Tenant,
        destination => Filter}) =:= allow.

maybe_takeover(Pid) when is_pid(Pid), Pid =/= self() ->
    Pid ! {ws_takeover, self()},
    ok;
maybe_takeover(_) ->
    ok.

session_subs(ClientId) ->
    lists:foldl(
      fun(#{sub_ref := Ref, filter := Filter, qos := QoS}, Acc) ->
              Acc#{Ref => #{filter => Filter, qos => QoS}}
      end, #{}, broker_subscription:subscriptions(ClientId)).

do_subscribe(_Map, #st{client_id = undefined} = St) ->
    {noreply, send_error(<<"not_connected">>, <<"send connect first">>, St)};
do_subscribe(Map, St) ->
    Id = maps:get(<<"id">>, Map, null),
    case maps:get(<<"destination">>, Map, undefined) of
        Filter when is_binary(Filter), Filter =/= <<>> ->
            QoS = maps:get(<<"qos">>, Map, 1),
            Kind = maps:get(<<"kind">>, Map, <<"exclusive">>),
            case {valid_filter(Filter), valid_qos(QoS), Kind} of
                {true, true, <<"exclusive">>} ->
                    %% ACL gate before the subscription is registered: a refused
                    %% subscribe never reaches `broker_subscription', so the
                    %% client gets no usable `SubRef' (mirrors NATS/CoAP, and
                    %% AMQP's consume gate). The `suback' carries `granted =>
                    %% false' with reason `forbidden', the same refusal shape the
                    %% shared/invalid-filter cases use.
                    case acl_subscribe_allowed(Filter, St) of
                        false ->
                            broker_metrics:inc(authz_failures),
                            logger:warning("ws subscribe not authorized "
                                           "filter=~p principal=~p",
                                           [Filter, St#st.principal]),
                            {noreply, send_json(#{<<"op">> => <<"suback">>,
                                                  <<"id">> => Id,
                                                  <<"destination">> => Filter,
                                                  <<"granted">> => false,
                                                  <<"reason">> => <<"forbidden">>}, St)};
                        true ->
                            case broker_subscription:subscribe(St#st.client_id,
                                                               Filter, QoS,
                                                               sub_tenant(St)) of
                                {ok, Ref} ->
                                    Subs = (St#st.subs)#{Ref => #{filter => Filter, qos => QoS}},
                                    St1 = catch_up_ref(Ref, QoS, St#st{subs = Subs}),
                                    {noreply, send_json(#{<<"op">> => <<"suback">>,
                                                          <<"id">> => Id,
                                                          <<"destination">> => Filter,
                                                          <<"qos">> => QoS}, St1)};
                                {error, Reason} ->
                                    {noreply, send_json(#{<<"op">> => <<"suback">>, <<"id">> => Id,
                                                          <<"destination">> => Filter,
                                                          <<"granted">> => false,
                                                          <<"reason">> => reason_bin(Reason)}, St)}
                            end
                    end;
                {true, true, _} ->
                    {noreply, send_json(#{<<"op">> => <<"suback">>, <<"id">> => Id,
                                          <<"destination">> => Filter,
                                          <<"granted">> => false,
                                          <<"reason">> => <<"shared subscriptions are not supported (S5 WebSocket v1)">>}, St)};
                {false, _, _} ->
                    {noreply, send_json(#{<<"op">> => <<"suback">>, <<"id">> => Id,
                                          <<"destination">> => Filter,
                                          <<"granted">> => false,
                                          <<"reason">> => <<"invalid filter">>}, St)};
                {_, false, _} ->
                    {noreply, send_json(#{<<"op">> => <<"suback">>, <<"id">> => Id,
                                          <<"destination">> => Filter,
                                          <<"granted">> => false,
                                          <<"reason">> => <<"qos must be 0 or 1">>}, St)}
            end;
        _ ->
            {noreply, send_error(<<"bad_request">>, <<"destination is required">>, St)}
    end.

do_unsubscribe(_Map, #st{client_id = undefined} = St) ->
    {noreply, send_error(<<"not_connected">>, <<"send connect first">>, St)};
do_unsubscribe(Map, St) ->
    Id = maps:get(<<"id">>, Map, null),
    case maps:get(<<"destination">>, Map, undefined) of
        Filter when is_binary(Filter) ->
            _ = broker_subscription:unsubscribe(St#st.client_id, Filter),
            Subs = maps:filter(fun(_Ref, #{filter := F}) -> F =/= Filter end, St#st.subs),
            {noreply, send_json(#{<<"op">> => <<"unsuback">>, <<"id">> => Id,
                                  <<"destination">> => Filter}, St#st{subs = Subs})};
        _ ->
            {noreply, send_error(<<"bad_request">>, <<"destination is required">>, St)}
    end.

do_publish(_Map, #st{client_id = undefined} = St) ->
    {noreply, send_error(<<"not_connected">>, <<"send connect first">>, St)};
do_publish(Map, St) ->
    Id = maps:get(<<"id">>, Map, null),
    case maps:get(<<"destination">>, Map, undefined) of
        Destination when is_binary(Destination), Destination =/= <<>> ->
            QoS = maps:get(<<"qos">>, Map, 1),
            MaxBytes = max_publish_bytes(),
            case {valid_qos(QoS), payload(Map)} of
                {true, {ok, Payload}} when byte_size(Payload) =< MaxBytes ->
                    %% ACL gate before anything is stored or routed: an
                    %% authenticated principal may only publish to a destination
                    %% its rules allow (the same gate NATS/Kafka/Pulsar/AMQP
                    %% run). Anonymous connections stay out of the ACL under the
                    %% `allow'/rule-list postures and are refused only under the
                    %% `deny' posture, so a WS client cannot dodge the posture by
                    %% switching protocol.
                    case acl_publish_allowed(Destination, St) of
                        false ->
                            broker_metrics:inc(authz_failures),
                            logger:warning("ws publish not authorized "
                                           "destination=~p principal=~p",
                                           [Destination, St#st.principal]),
                            {noreply, send_error(<<"forbidden">>,
                                                 <<"not authorized">>, St)};
                        true ->
                            publish(Destination, QoS, Payload, Id, ce_headers(Map), St)
                    end;
                {true, {ok, _TooBig}} ->
                    {noreply, send_error(<<"payload_too_large">>, <<"max_publish_bytes">>, St)};
                {true, {error, Reason}} ->
                    {noreply, send_error(<<"bad_payload">>, reason_bin(Reason), St)};
                {false, _} ->
                    {noreply, send_error(<<"bad_qos">>, <<"qos must be 0 or 1">>, St)}
            end;
        _ ->
            {noreply, send_error(<<"bad_request">>, <<"destination is required">>, St)}
    end.

publish(Destination, QoS, Payload, Id, Headers, #st{client_id = ClientId, tenant = Tenant} = St) ->
    MsgId = message_id(),
    Msg = #broker_message{message_id = MsgId,
                          tenant_id = Tenant,
                          destination = Destination,
                          partition_id = 0,
                          payload = Payload,
                          payload_encoding = payload_encoding(Payload),
                          headers = Headers,
                          proto_meta = #{<<"ws">> => #{<<"client_id">> => ClientId}},
                          persistence = durable,
                          reliability = fsync,
                          created_at = erlang:system_time(millisecond),
                          expires_at = undefined,
                          event = undefined},
    Ctx = #route_ctx{tenant_id = Tenant, publisher = ClientId, reliability = fsync},
    case broker_event:apply_policy(Msg) of
        {ok, Accepted} ->
            route_and_store(Destination, QoS, Id, Accepted, Ctx, St);
        {error, EventReason} ->
            {noreply, send_error(<<"cloudevent_rejected">>,
                                 reason_bin(EventReason), St)}
    end.

route_and_store(Destination, QoS, Id, Msg, Ctx, St) ->
    case broker_router:env() of
        {ok, Env} ->
            Backend = application:get_env(broker_router, backend, broker_router_hash),
            case Backend:route(Destination, Ctx, Env) of
                {ok, Routes} ->
                    case store_routes(Routes, Msg, []) of
                        {ok, Offsets} ->
                            {noreply, send_json(#{<<"op">> => <<"puback">>, <<"id">> => Id,
                                                  <<"destination">> => Destination,
                                                  <<"qos">> => QoS,
                                                  <<"offsets">> => Offsets}, St)};
                        {error, Reason} ->
                            {noreply, send_error(<<"append_failed">>, reason_bin(Reason), St)}
                    end;
                {error, Reason} ->
                    {noreply, send_error(<<"route_failed">>, reason_bin(Reason), St)}
            end;
        {error, Reason} ->
            {noreply, send_error(<<"router_unavailable">>, reason_bin(Reason), St)}
    end.

%% The WS application frame is a JSON object; CloudEvents Binary Mode rides on
%% top-level `ce-*' keys (project binding, docs/protocol-compatibility.md
%% §4.10). Only binary values are binding attributes.
ce_headers(Map) ->
    Trace = broker_event_trace:enabled(),
    maps:filter(fun(K, V) ->
                        is_binary(K) andalso is_binary(V) andalso
                            (is_ce_key(K) orelse K =:= <<"content-type">> orelse
                             (Trace andalso is_trace_key(K)))
                end, Map).

is_ce_key(<<"ce-", _/binary>>) -> true;
is_ce_key(_) -> false.

%% W3C Trace Context (README §10.2) is not a CloudEvents attribute: it rides
%% beside the `ce-*' keys in the same neutral header map.  It is only admitted
%% when the deployment opted into propagation; otherwise a client-supplied
%% `traceparent' is dropped at the door, like any other unknown header.
is_trace_key(<<"traceparent">>) -> true;
is_trace_key(<<"tracestate">>) -> true;
is_trace_key(_) -> false.

store_routes([], _Msg, Acc) ->
    {ok, lists:reverse(Acc)};
store_routes([{P, Refs} | Rest], Msg, Acc) ->
    PartitionMsg = Msg#broker_message{partition_id = P},
    try broker_queue:append(P, PartitionMsg, fsync) of
        {ok, Offset} ->
            _ = try
                broker_subscription:dispatch(Refs, {P, Offset, PartitionMsg})
            catch
                _:_ -> ok
            end,
            store_routes(Rest, Msg, [Offset | Acc]);
        {error, Reason} ->
            {error, Reason}
    catch
        Class:Reason -> {error, {append_crashed, {Class, Reason}}}
    end.

do_ack(Map, #st{client_id = ClientId} = St) ->
    Id = maps:get(<<"delivery_id">>, Map, undefined),
    case maps:take(Id, St#st.pending) of
        {#{refs := Refs, partition := P, offset := O}, Pending} ->
            %% Ack failure in batch mode means the client got ackack but the
            %% broker's cursor will not advance, leading to redelivery.
            lists:foreach(
              fun(Ref) ->
                  try broker_subscription:ack(Ref, P, O, ClientId)
                  catch Class:Reason ->
                      logger:error("WS ack failed for client ~p delivery ~p "
                                   "partition ~p offset ~p: ~p:~p (cursor "
                                   "stalled, client thinks acked)",
                                   [ClientId, Id, P, O, Class, Reason])
                  end
              end,
              Refs),
            {noreply, send_json(#{<<"op">> => <<"ackack">>, <<"delivery_id">> => Id},
                                St#st{pending = Pending})};
        error ->
            {noreply, send_error(<<"unknown_delivery">>, <<"no such delivery_id">>, St)}
    end.

%%%_* Delivery -------------------------------------------------------------

deliver_refs(Refs, P, O, Msg, St) ->
    Mine = [Ref || Ref <- Refs, maps:is_key(Ref, St#st.subs)],
    case Mine of
        [] ->
            St;
        _ ->
            QoS = lists:max([maps:get(qos, maps:get(Ref, St#st.subs)) || Ref <- Mine]),
            St1 = deliver(Mine, QoS, P, O, Msg, St),
            case QoS of
                0 ->
                    lists:foreach(
                      fun(Ref) ->
                              _ = try
                                  broker_subscription:ack(
                                  Ref, P, O, St#st.client_id)
                              catch
                                  _:_ -> ok
                              end
                      end, Mine),
                    St1;
                _ ->
                    St1
            end
    end.

deliver(Refs, QoS, P, O, Msg, St) ->
    case already_seen(Refs, P, O, St) of
        true ->
            St;
        false ->
            Filters = [maps:get(filter, maps:get(Ref, St#st.subs)) || Ref <- Refs],
            Header = #{<<"op">> => <<"message">>,
                       <<"subscriptions">> => Filters,
                       <<"destination">> => Msg#broker_message.destination,
                       <<"partition">> => P,
                       <<"offset">> => O,
                       <<"qos">> => QoS,
                       <<"message_id">> => Msg#broker_message.message_id,
                       <<"tenant">> => Msg#broker_message.tenant_id,
                       %% The raw bytes travel in the binary frame body; the
                       %% header repeats them base64-encoded so a text-only
                       %% client can read the same delivery without decoding
                       %% the binary envelope.
                       <<"payload_b64">> => base64:encode(Msg#broker_message.payload)},
            {Id, St1} = case QoS of
                            0 -> {null, St};
                            _ ->
                                D = St#st.next_delivery,
                                {D, St#st{next_delivery = D + 1,
                                          pending = maps:put(D, #{refs => Refs,
                                                                  partition => P,
                                                                  offset => O},
                                                             St#st.pending)}}
                        end,
            Header1 = Header#{<<"delivery_id">> => Id},
            %% CloudEvents Binary Mode round-trips through the same JSON
            %% envelope: every `ce-*' header the publisher supplied is echoed
            %% with the delivery, so a consumer can rebuild the event view.
            Header2 = maps:merge(Header1, ce_headers(Msg#broker_message.headers)),
            _ = send_binary(3, Header2, Msg#broker_message.payload, St1),
            Seen = lists:foldl(fun(Ref, Acc) -> maps:put({Ref, P}, O, Acc) end,
                               St1#st.seen, Refs),
            St1#st{seen = Seen}
    end.

already_seen(Refs, P, O, St) ->
    lists:any(
      fun(Ref) ->
              case maps:get({Ref, P}, St#st.seen, -1) of
                  Last when is_integer(Last) -> O =< Last;
                  _ -> false
              end
      end, Refs).

%%%_* Catch-up -------------------------------------------------------------

catch_up(St) ->
    lists:foldl(
      fun({Ref, #{qos := QoS}}, Acc) -> catch_up_ref(Ref, QoS, Acc) end,
      St, maps:to_list(St#st.subs)).

catch_up_ref(Ref, QoS, St) ->
    case maps:is_key(Ref, St#st.subs) of
        true ->
            lists:foldl(fun(P, Acc) -> catch_up_partition(Ref, QoS, P, Acc) end,
                        St, broker_queue:partition_ids());
        false ->
            St
    end.

catch_up_partition(Ref, QoS, P, St) ->
    case broker_subscription:cursor(Ref, P) of
        {ok, From} -> catch_up_pages(Ref, QoS, P, From, St, 0);
        _ -> St
    end.

catch_up_pages(_Ref, _QoS, _P, _From, St, N) when N >= 1000 ->
    St;
catch_up_pages(Ref, QoS, P, From, St, N) ->
    try broker_queue:read_from(P, From, 100) of
        {ok, [], _Next} ->
            St;
        {ok, Rows, _Next} when is_list(Rows) ->
            St1 = lists:foldl(
                    fun({O, Msg}, Acc) -> deliver([Ref], QoS, P, O, Msg, Acc) end,
                    St, Rows),
            case QoS of
                0 ->
                    lists:foreach(
                      fun({O, _}) ->
                              _ = try
                                  broker_subscription:ack(
                                  Ref, P, O, St1#st.client_id)
                              catch
                                  _:_ -> ok
                              end
                      end, Rows),
                    ok;
                _ ->
                    ok
            end,
            Last = element(1, lists:last(Rows)),
            catch_up_pages(Ref, QoS, P, Last + 1, St1, N + 1);
        _ ->
            St
    catch
        _:_ -> St
    end.

%%%_* Wire helpers ---------------------------------------------------------

send_json(Map, St) ->
    send_frame(1, json:encode(Map), St).

send_binary(Op, Header, Payload, St) ->
    Encoded = iolist_to_binary(json:encode(Header)),
    send_frame(2, <<Op:8, (byte_size(Encoded)):32, Encoded/binary, Payload/binary>>, St).

send_frame(Op, Payload, #st{socket = undefined} = St) ->
    _ = Payload,
    _ = Op,
    St;
send_frame(Op, Payload, St) ->
    _ = raw_send(ws_frame:encode(Op, Payload), St),
    St.

send_close(Code, Reason, St) ->
    _ = raw_send(ws_frame:encode(8, ws_frame:close_payload(Code, Reason)), St),
    ok.

raw_send(IoData, #st{socket = undefined}) ->
    _ = IoData,
    ok;
raw_send(IoData, #st{transport = T, socket = S}) ->
    T:send(S, IoData).

send_error(Code, Reason, St) ->
    send_json(#{<<"op">> => <<"error">>, <<"code">> => Code,
                <<"reason">> => Reason}, St).

set_active(#st{transport = T, socket = S}) ->
    T:setopts(S, [{active, once}]).

%%%_* Helpers --------------------------------------------------------------

decode_json(Bin) ->
    try {ok, json:decode(Bin)}
    catch _:Reason -> {error, Reason}
    end.

payload(Map) ->
    case {maps:get(<<"payload">>, Map, undefined),
          maps:get(<<"payload_b64">>, Map, undefined),
          maps:get(<<"payload_raw">>, Map, undefined)} of
        {undefined, undefined, undefined} -> {ok, <<>>};
        {undefined, undefined, Raw} when is_binary(Raw) -> {ok, Raw};
        {undefined, B64, undefined} when is_binary(B64) ->
            try {ok, base64:decode(B64)} catch _:_ -> {error, invalid_base64} end;
        {P, undefined, undefined} when is_binary(P) -> {ok, P};
        _ -> {error, ambiguous_payload}
    end.

payload_encoding(<<>>) -> raw;
payload_encoding(Payload) ->
    case unicode:characters_to_binary(Payload) of
        Payload -> text;
        _ -> binary
    end.

valid_qos(Q) -> Q =:= 0 orelse Q =:= 1.

valid_filter(<<>>) -> false;
valid_filter(Filter) ->
    %% `+' matches one level; `#' matches the rest. The same rules MQTT uses,
    %% expressed locally so the WS adapter does not depend on MQTT internals.
    try
        Levels = binary:split(Filter, <<"/">>, [global]),
        valid_levels(Levels, true)
    catch _:_ -> false
    end.

valid_levels([], _Last) -> true;
valid_levels([<<"#">>], true) -> true;
valid_levels([<<"#">> | _], _) -> false;
valid_levels([<<"+">> | Rest], Last) -> valid_levels(Rest, Last);
valid_levels([Level | Rest], Last) ->
    case binary:match(Level, [<<"+">>, <<"#">>]) of
        nomatch -> valid_levels(Rest, Last);
        _ -> false
    end.

message_id() ->
    base64:encode(crypto:strong_rand_bytes(12)).

reason_bin(Reason) when is_binary(Reason) -> Reason;
reason_bin(Reason) -> iolist_to_binary(io_lib:format("~p", [Reason])).

max_frame_bytes() ->
    application:get_env(broker_proto_ws, max_frame_bytes, 16777216).

max_publish_bytes() ->
    application:get_env(broker_proto_ws, max_publish_bytes, 1048576).

cleanup(#st{client_id = undefined, principal = Principal} = _St) ->
    %% MQ-17 #10: total even before any session/principal was established.
    _ = broker_revocation:unregister_session(Principal, self()),
    ok;
cleanup(#st{client_id = ClientId, clean = Clean} = St) ->
    %% MQ-17 #10: drop this session from the revocation index on every ending.
    _ = broker_revocation:unregister_session(St#st.principal, self()),
    _ = try broker_subscription:detach(ClientId, self()) catch _:_ -> ok end,
    _ = Clean,
    ok.
