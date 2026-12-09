%% @doc Pulsar binary protocol connection (S5, ADR-006, README §11.1).
%%
%% The adapter speaks enough of Pulsar's protobuf wire protocol for the
%% official Java client to connect, create producers and consumers, publish,
%% consume, ack and seek. Messages still travel the broker's normal path:
%% `broker_queue' (fsync) plus `pulsar_subscriptions' for delivery; there is
%% no Pulsar-specific storage (ADR-006).
%%
%% Topic model: a Pulsar topic `t' maps to destination `pulsar/t' on broker
%% partition 0. Entry ids are topic-relative offsets (the record's index among
%% this topic's records), the same convention the Kafka adapter uses.
%%
%% Version posture: connected with protocol version 15 (pre broker-entry
%% metadata), one non-flexible command set; scope and limits are documented in
%% `docs/protocol-compatibility.md' §4.9.
-module(pulsar_conn).

-behaviour(gen_server).

-export([start_link/3]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2,
         code_change/3]).

-include_lib("broker_core/include/broker_message.hrl").
-include_lib("broker_router/include/broker_router.hrl").

-define(SERVER_VERSION, <<"UnifiedMQ-Pulsar-0.1.0">>).
-define(PROTOCOL_VERSION, 15).
-define(TENANT, <<"t0">>).
-define(DEFAULT_HOST, <<"127.0.0.1">>).
-define(PARTITION, 0).

%% ServerError codes used by this adapter (PulsarApi.proto).
-define(ERROR_UNKNOWN, 0).
-define(ERROR_AUTHENTICATION, 3).
-define(ERROR_AUTHORIZATION, 4).
-define(ERROR_CONSUMER_BUSY, 5).
-define(ERROR_SUBSCRIPTION_NOT_FOUND, 12).
-define(ERROR_CONSUMER_NOT_FOUND, 13).
-define(ERROR_PRODUCER_BUSY, 16).
-define(ERROR_UNSUPPORTED_VERSION, 10).
-define(MAX_FRAME_SIZE, 5 * 1024 * 1024).

-record(st, {ref :: term(),
             transport :: module() | undefined,
             socket :: term() | undefined,
             connected = false :: boolean(),
             client_version = <<>> :: binary(),
             tenant = ?TENANT :: binary(),
             principal = undefined :: binary() | undefined,
             producers = #{} :: #{integer() => map()},
             producer_history = #{} :: #{{binary(), binary()} => map()},
             consumers = #{} :: #{{integer(), integer()} => {binary(), binary(), term()}},
             seek = undefined :: undefined | {pid(), reference(), integer(), binary(), binary(),
                                               term(), term(), non_neg_integer()},
             registry_monitor :: reference() | undefined,
             deadline_timer = undefined :: reference() | undefined,
             port = 0 :: inet:port_number(),
             %% S12-B (ADR-032 D7): whether this connection holds a row in
             %% `connections_current'. Metrics may be off, in which case nothing was
             %% added and `connection_closed/1' must not subtract.
             counted = false :: boolean(),
             %% S12-B: node-level admission lease, taken on the CONNECT command
             %% (Pulsar's first frame) and released in `terminate/2'.
             admission = undefined :: undefined | broker_admission:lease()}).

%%%_* Lifecycle -----------------------------------------------------------

start_link(Ref, Transport, Opts) ->
    gen_server:start_link(?MODULE, {Ref, Transport, Opts}, []).

init({Ref, Transport, _Opts}) ->
    Registry = erlang:monitor(process, pulsar_subscriptions),
    {ok, #st{ref = Ref, transport = Transport, port = ranch:get_port(Ref),
             registry_monitor = Registry,
             counted = broker_metrics:connection_opened()}}.

terminate(_Reason, #st{consumers = Consumers, counted = Counted,
                       registry_monitor = Registry} = St) ->
    cancel_timer(St#st.deadline_timer),
    demonitor_registry(Registry),
    %% MQ-17 #10: drop this session from the revocation index on every ending.
    %% Total, so the pre-auth paths (`principal = undefined') are a no-op.
    _ = broker_revocation:unregister_session(St#st.principal, self()),
    close_socket(St),
    ok = broker_metrics:connection_closed(Counted),
    ok = broker_admission:release(St#st.admission),
    maps:foreach(fun({ConsumerId, _RequestId}, {Topic, Sub, Registration}) ->
                         _ = try
                             pulsar_subscriptions:close_consumer(
                               St#st.tenant, Topic, Sub, ConsumerId, Registration, self())
                         catch
                             _:_ -> ok
                         end
                 end, Consumers),
    ok.

demonitor_registry(undefined) -> ok;
demonitor_registry(Ref) -> erlang:demonitor(Ref, [flush]).

demonitor_seek_worker(Ref) ->
    erlang:demonitor(Ref, [flush]),
    ok.

close_socket(#st{transport = undefined}) -> ok;
close_socket(#st{socket = undefined}) -> ok;
close_socket(#st{transport = Transport, socket = Socket}) ->
    try Transport:close(Socket) of _ -> ok catch _:_ -> ok end.

%%%_* gen_server ----------------------------------------------------------

handle_call(_Req, _From, St) ->
    {reply, {error, unsupported}, St}.

handle_cast(_Msg, St) ->
    {noreply, St}.

handle_info({handshake, _Ref, Transport, Socket, _Timeout}, St) ->
    St1 = St#st{transport = Transport, socket = Socket},
    %% ranch filters `packet` out of listen socket options, so an accepted
    %% socket is raw: switch it to 4-byte framing here, then arm the first
    %% active-once read.
    case Transport:setopts(Socket, [{packet, 4}, {packet_size, ?MAX_FRAME_SIZE}]) of
        ok -> rearm(St1);
        {error, Reason} -> {stop, {socket_error, Reason}, St1}
    end;
handle_info({tcp, Socket, Frame}, #st{socket = Socket} = St) ->
    on_frame(Frame, St);
handle_info({ssl, Socket, Frame}, #st{socket = Socket} = St) ->
    on_frame(Frame, St);
handle_info({tcp_closed, Socket}, #st{socket = Socket} = St) ->
    {stop, normal, St};
handle_info({ssl_closed, Socket}, #st{socket = Socket} = St) ->
    {stop, normal, St};
handle_info({tcp_error, Socket, Reason}, #st{socket = Socket} = St) ->
    {stop, {socket_error, Reason}, St};
handle_info({ssl_error, Socket, Reason}, #st{socket = Socket} = St) ->
    {stop, {socket_error, Reason}, St};
handle_info({'DOWN', Registry, process, _Pid, _Reason},
            #st{registry_monitor = Registry} = St) ->
    {stop, {subscription_registry_restarted, St#st.connected}, St};
handle_info({timeout, Ref, Kind}, #st{deadline_timer = Ref} = St) ->
    {stop, {Kind, St#st.connected}, St};
handle_info({timeout, _Ref, _Kind}, St) ->
    {noreply, St};
handle_info({seek_result, Worker, Result},
            #st{seek = {Worker, Monitor, ConsumerId, Topic, Sub,
                        Previous, Pending, RequestId}} = St) ->
    demonitor_seek_worker(Monitor),
    St1 = St#st{seek = undefined},
    IsCurrent = consumer_registration(ConsumerId, Topic, Sub, St1) =:= Pending,
    case Result of
        {ok, _Generation, Registrations} ->
            case IsCurrent of
                true ->
                    %% The registry detached this consumer and kept the
                    %% subscription cursor at the seeked position. Tell the
                    %% client to drop the consumer and resubscribe: that is the
                    %% Pulsar SEEK handshake (pulsar-client-go only clears its
                    %% dispatch pause on the reconnect that follows
                    %% CommandCloseConsumer). SUCCESS comes first so the pending
                    %% seek request completes before the close.
                    St2 = update_seek_registrations(Topic, Sub, Registrations, St1),
                    St3 = remove_consumer(ConsumerId, St2),
                    {noreply, St4} = send(pulsar_codec:encode_success(RequestId), St3),
                    send(pulsar_codec:encode_close_consumer(ConsumerId, RequestId),
                         St4);
                false ->
                    send(pulsar_codec:encode_success(RequestId), St1)
            end;
        {error, 4} ->
            deny_consume(Topic, St1),
            send_error(RequestId, ?ERROR_AUTHORIZATION, <<"authorization failed">>,
                       restore_pending_registration(ConsumerId, Pending, Previous, St1));
        {error, Code, _Generation, Registrations} ->
            St2 = case IsCurrent of
                      true -> update_seek_registrations(Topic, Sub, Registrations, St1);
                      false -> St1
                  end,
            send_error(RequestId, Code, <<"seek rejected">>, St2);
        {error, Code} ->
            send_error(RequestId, Code, <<"seek rejected">>,
                       restore_pending_registration(ConsumerId, Pending, Previous, St1))
    end;
handle_info({'DOWN', Monitor, process, Worker, _Reason},
            #st{seek = {Worker, Monitor, _ConsumerId, _Topic, _Sub,
                        _Previous, _Pending, _Request}} = St) ->
    {stop, {seek_worker_failed, Worker}, St};
handle_info({pulsar_unsubscribe, Topic, Sub, Registrations}, St) ->
    Consumers = maps:filter(
                  fun({Id, _Req}, {T, S, R}) ->
                          not (T =:= Topic andalso S =:= Sub andalso
                               registration_removed(Id, R, Registrations))
                  end, St#st.consumers),
    {St2, CancelledRequest} = cancel_pending_seek(Topic, Sub, Registrations, St),
    St1 = St2#st{consumers = Consumers},
    case CancelledRequest of
        undefined -> {noreply, St1};
        RequestId ->
            send_error(RequestId, 12, <<"seek rejected">>, St1)
    end;
handle_info({pulsar_registration, ConsumerId, Topic, Sub, ExpectedPrevious,
             Registration, Barrier}, St) ->
    St1 = apply_consumer_registration(ConsumerId, Topic, Sub, ExpectedPrevious,
                                      Registration, St),
    case find_delivery_consumer(ConsumerId, Topic, Sub, Registration, St1) of
        true -> pulsar_subscriptions ! {pulsar_registration_applied, Barrier, self()};
        false -> ok
    end,
    {noreply, St1};
handle_info({pulsar_deliver, ConsumerId, Topic, Sub, Registration, EntryId, Msg, RedeliveryCount}, St) ->
    %% Authorization and cursor mutation are one registry-side decision. A
    %% second check here could drop an already-reserved record after revocation.
    case find_delivery_consumer(ConsumerId, Topic, Sub, Registration, St) of
        false ->
            {noreply, St};
        true ->
            {Command, Payload} =
                pulsar_codec:encode_message(ConsumerId, EntryId,
                                            RedeliveryCount,
                                            Msg#broker_message.payload),
            Metadata = pulsar_codec:encode_message_metadata(metadata(Msg)),
            Frame = pulsar_codec:encode_payload_frame(Command, Metadata, Payload),
            send(Frame, St)
    end;
handle_info(broker_revocation_evict, St) ->
    %% MQ-17 #10: the revoked principal names this session. No close-frame
    %% stage here; stop and let ranch close the socket.
    {stop, normal, St};
handle_info(_Other, St) ->
    {noreply, St}.

code_change(_OldVsn, St, _Extra) ->
    {ok, St}.

%%%_* Input ---------------------------------------------------------------

on_frame(Frame, St) ->
    case pulsar_codec:decode_complete_frame(Frame) of
        {ok, Command, Tail} ->
            case incoming_payload(Command, Tail) of
                false -> {stop, {invalid_frame, {unexpected_payload, maps:get(type, Command)}}, St};
                true ->
                    Result = case Command of
                                 #{type := connect} -> dispatch(Command, Tail, St);
                                 _ when St#st.connected =:= false ->
                                     require_connect(Command, St);
                                 _ -> dispatch(Command, Tail, St)
                             end,
                    case Result of
                        {noreply, St1} -> rearm(St1);
                        Other -> Other
                    end
            end;
        more ->
            rearm(St);
        {error, Reason} ->
            {stop, {invalid_frame, Reason}, St}
    end.

incoming_payload(#{type := send}, _Tail) -> true;
incoming_payload(_Command, <<>>) -> true;
incoming_payload(_Command, _Tail) -> false.

rearm(St) ->
    St1 = arm_deadline(St),
    case set_active(St1) of
        ok -> {noreply, St1};
        {error, Reason} -> {stop, {socket_error, Reason}, St1}
    end.

arm_deadline(#st{connected = false,
                 deadline_timer = Existing} = St) when Existing =/= undefined ->
    St;
arm_deadline(St) ->
    cancel_timer(St#st.deadline_timer),
    {Kind, Timeout} = case St#st.connected of
                         true -> {idle_timeout, timeout_ms(idle_timeout_ms, 30000)};
                         false -> {handshake_timeout, timeout_ms(handshake_timeout_ms, 5000)}
                     end,
    case Timeout of
        infinity -> St#st{deadline_timer = undefined};
        _ ->
            St#st{deadline_timer = erlang:start_timer(Timeout, self(), Kind)}
    end.

cancel_timer(undefined) -> ok;
cancel_timer(Ref) -> erlang:cancel_timer(Ref).

timeout_ms(Key, Default) ->
    case application:get_env(broker_proto_pulsar, Key, Default) of
        infinity -> infinity;
        Value when is_integer(Value), Value > 0 -> Value;
        _ -> Default
    end.

require_connect(Command, St) ->
    RequestId = maps:get(request_id, Command, 0),
    send_error(RequestId, ?ERROR_AUTHENTICATION, <<"CONNECT required">>, St).

set_active(#st{transport = T, socket = S}) ->
    T:setopts(S, [{active, once}]).

dispatch(#{type := connect}, _Tail, #st{connected = true} = St) ->
    send_error(0, ?ERROR_AUTHENTICATION, <<"already connected">>, St);
dispatch(#{type := connect} = Cmd, _Tail, St) ->
    %% S12-B (ADR-032 D7): CONNECT is Pulsar's first frame, so it is the first
    %% point a refusal can be encoded for a client that is listening for one.
    case admit(St) of
        {ok, St0} -> do_connect(Cmd, St0);
        {error, St0} ->
            %% `ERROR_UNKNOWN' with an explanatory message: Pulsar's server error
            %% table has no "capacity" code, and inventing one would be a code the
            %% official client cannot map.
            {noreply, St1} = send_error(0, ?ERROR_UNKNOWN,
                                        <<"broker is at connection capacity">>,
                                        St0),
            {stop, normal, St1}
    end;
dispatch(#{type := partitioned_metadata} = Cmd, _Tail, St) ->
    Topic = maps:get(topic, Cmd),
    case consume_allowed(Topic, St) orelse acl_publish_allowed(Topic, St) of
        true ->
            Response = pulsar_codec:encode_partitioned_metadata_response(
                         maps:get(request_id, Cmd), 0),
            send(Response, St);
        false ->
            deny_consume(Topic, St),
            send_error(maps:get(request_id, Cmd), ?ERROR_AUTHORIZATION,
                       <<"authorization failed">>, St)
    end;
dispatch(#{type := lookup} = Cmd, _Tail, St) ->
    Topic = maps:get(topic, Cmd),
    case consume_allowed(Topic, St) orelse acl_publish_allowed(Topic, St) of
        true ->
            Url = broker_url(St),
            Response = pulsar_codec:encode_lookup_response(
                         maps:get(request_id, Cmd), Url, true),
            send(Response, St);
        false ->
            deny_consume(Topic, St),
            send_error(maps:get(request_id, Cmd), ?ERROR_AUTHORIZATION,
                       <<"authorization failed">>, St)
    end;
dispatch(#{type := producer} = Cmd, _Tail, St) ->
    Topic = maps:get(topic, Cmd),
    ProducerId = maps:get(producer_id, Cmd),
    RequestId = maps:get(request_id, Cmd),
    Name = case maps:get(producer_name, Cmd) of
               <<>> -> producer_name(ProducerId);
               N -> N
           end,
    case acl_publish_allowed(Topic, St) of
        false ->
            deny_publish(Topic, St),
            send_error(RequestId, ?ERROR_AUTHORIZATION,
                       <<"authorization failed">>, St);
        true ->
            case maps:find(ProducerId, St#st.producers) of
                {ok, #{topic := ExistingTopic, name := ExistingName}}
                  when ExistingTopic =:= Topic, ExistingName =:= Name ->
                    recreate_producer(Cmd, ProducerId, Topic, Name, St);
                {ok, _} ->
                    send_error(RequestId, ?ERROR_PRODUCER_BUSY,
                               <<"producer id already in use">>, St);
                error ->
                    case lists:any(fun(#{topic := T, name := N}) ->
                                          T =:= Topic andalso N =:= Name
                                  end, maps:values(St#st.producers)) of
                        true ->
                            send_error(RequestId, ?ERROR_PRODUCER_BUSY,
                                       <<"producer name already in use">>, St);
                        false ->
                            Used = lists:sum([byte_size(maps:get(topic, P)) +
                                              byte_size(maps:get(name, P)) ||
                                              P <- maps:values(St#st.producers)]),
                            case Used + byte_size(Topic) + byte_size(Name) =<
                                     positive_int(max_producer_identity_bytes, 1048576) of
                                false ->
                                    send_error(RequestId, ?ERROR_PRODUCER_BUSY,
                                               <<"producer identity limit reached">>, St);
                                true ->
                                    Count = map_size(St#st.producers) +
                                            map_size(St#st.producer_history),
                                    Limit = positive_int(max_producers_per_connection, 1024),
                                    case maps:is_key(producer_key(Topic, Name), St#st.producer_history) of
                                        true when Count =< Limit ->
                                            recreate_producer(Cmd, ProducerId, Topic, Name, St);
                                        true ->
                                            send_error(RequestId, ?ERROR_PRODUCER_BUSY,
                                                       <<"producer limit reached">>, St);
                                        false when Count < Limit ->
                                            recreate_producer(Cmd, ProducerId, Topic, Name, St);
                                        false ->
                                            send_error(RequestId, ?ERROR_PRODUCER_BUSY,
                                                       <<"producer limit reached">>, St)
                                    end
                            end
                    end
            end
    end;
dispatch(#{type := send} = Cmd, Tail, St) ->
    handle_send(Cmd, Tail, St);
dispatch(#{type := subscribe, sub_type := key_shared} = Cmd, _Tail, St) ->
    send_error(maps:get(request_id, Cmd), ?ERROR_UNSUPPORTED_VERSION,
               <<"Key_Shared is not supported">>, St);
dispatch(#{type := subscribe} = Cmd, _Tail, St) ->
    Topic = maps:get(topic, Cmd),
    Sub = maps:get(subscription, Cmd),
    ConsumerId = maps:get(consumer_id, Cmd),
    RequestId = maps:get(request_id, Cmd),
    case find_consumer(ConsumerId, St) of
        {ok, _, _} ->
            send_error(RequestId, ?ERROR_CONSUMER_BUSY,
                       <<"consumer id already in use">>, St);
        error ->
            Used = lists:sum([byte_size(T) + byte_size(S) ||
                              {T, S, _R} <- maps:values(St#st.consumers)]),
            case map_size(St#st.consumers) >=
                     positive_int(max_consumers_per_connection, 1024) orelse
                 Used + byte_size(Topic) + byte_size(Sub) >
                     positive_int(max_consumer_identity_bytes, 1048576) of
                true ->
                    send_error(RequestId, ?ERROR_CONSUMER_BUSY,
                               <<"consumer limit reached">>, St);
                false ->
                    case consume_allowed(Topic, St) of
                false ->
                    deny_consume(Topic, St),
                    send_error(RequestId, ?ERROR_AUTHORIZATION,
                               <<"authorization failed">>, St);
                true ->
                    Principal = St#st.principal,
                    Tenant = St#st.tenant,
                    Authorize = fun() -> consume_allowed(Topic, Principal, Tenant) end,
                    case pulsar_subscriptions:subscribe(
                           St#st.tenant, Topic, Sub, maps:get(sub_type, Cmd),
                           ConsumerId, self(), maps:get(durable, Cmd),
                           maps:get(initial_position, Cmd), Authorize) of
                        {ok, Registration} ->
                            Consumers = maps:put({ConsumerId, RequestId},
                                                 {Topic, Sub, Registration},
                                                 St#st.consumers),
                            send(pulsar_codec:encode_success(RequestId),
                                 St#st{consumers = Consumers});
                        {error, Code} ->
                            send_error(RequestId, Code, <<"subscribe rejected">>, St)
                    end
                end
            end
    end;
dispatch(#{type := flow} = Cmd, _Tail, St) ->
    ConsumerId = maps:get(consumer_id, Cmd),
    case find_consumer(ConsumerId, St) of
        {ok, Topic, Sub} ->
            case consume_allowed(Topic, St) of
                true ->
                    Registration = consumer_registration(ConsumerId, Topic, Sub, St),
                    case pulsar_subscriptions:flow(St#st.tenant, Topic, Sub,
                                                   ConsumerId, maps:get(permits, Cmd),
                                                   Registration) of
                        ok -> ok;
                        {error, 4} -> deny_consume(Topic, St);
                        {error, _} -> ok
                    end;
                false ->
                    deny_consume(Topic, St)
            end;
        error ->
            ok
    end,
    {noreply, St};
dispatch(#{type := ack} = Cmd, _Tail, St) ->
    ConsumerId = maps:get(consumer_id, Cmd),
    RequestId = maps:get(request_id, Cmd, 0),
    Offsets = [EntryId || {_Ledger, EntryId} <- maps:get(message_ids, Cmd)],
    case find_consumer(ConsumerId, St) of
        {ok, Topic, Sub} ->
            Registration = consumer_registration(ConsumerId, Topic, Sub, St),
            case pulsar_subscriptions:ack(St#st.tenant, Topic, Sub, ConsumerId,
                                          maps:get(ack_type, Cmd), Offsets,
                                          Registration) of
                ok when RequestId =:= 0 ->
                    {noreply, St};
                ok ->
                    send(pulsar_codec:encode_ack_response(ConsumerId, RequestId), St);
                {error, Code} ->
                    send(pulsar_codec:encode_ack_response_error(
                           ConsumerId, RequestId, Code, <<"ack rejected">>), St)
            end;
        error ->
            send(pulsar_codec:encode_ack_response_error(
                   ConsumerId, RequestId, ?ERROR_CONSUMER_NOT_FOUND,
                   <<"unknown consumer">>), St)
    end;
dispatch(#{type := negative_ack} = Cmd, _Tail, St) ->
    ConsumerId = maps:get(consumer_id, Cmd),
    Offsets = [EntryId || {_Ledger, EntryId} <- maps:get(message_ids, Cmd)],
    case find_consumer(ConsumerId, St) of
        {ok, Topic, Sub} ->
            Registration = consumer_registration(ConsumerId, Topic, Sub, St),
            pulsar_subscriptions:negative_ack(
              St#st.tenant, Topic, Sub, ConsumerId, Offsets, Registration),
            {noreply, St};
        error ->
            {noreply, St}
    end;
dispatch(#{type := close_producer} = Cmd, _Tail, St) ->
    ProducerId = maps:get(producer_id, Cmd),
    case maps:take(ProducerId, St#st.producers) of
        {Producer, Producers} ->
            History = maps:put(producer_key(maps:get(topic, Producer),
                                            maps:get(name, Producer)),
                               maps:without([topic, name], Producer),
                               St#st.producer_history),
            send(pulsar_codec:encode_success(maps:get(request_id, Cmd)),
                 St#st{producers = Producers, producer_history = History});
        error ->
            send_error(maps:get(request_id, Cmd), ?ERROR_UNKNOWN,
                       <<"unknown producer">>, St)
    end;
dispatch(#{type := close_consumer} = Cmd, _Tail, #st{seek = Pending} = St)
  when Pending =/= undefined ->
    ConsumerId = maps:get(consumer_id, Cmd),
    case seek_owns(ConsumerId, St) of
        true -> send_error(maps:get(request_id, Cmd), ?ERROR_CONSUMER_BUSY,
                           <<"seek already in progress">>, St);
        false -> close_consumer(ConsumerId, maps:get(request_id, Cmd), St)
    end;
dispatch(#{type := close_consumer} = Cmd, _Tail, St) ->
    close_consumer(maps:get(consumer_id, Cmd), maps:get(request_id, Cmd), St);
dispatch(#{type := unsubscribe} = Cmd, _Tail, #st{seek = Pending} = St)
  when Pending =/= undefined ->
    ConsumerId = maps:get(consumer_id, Cmd),
    case seek_owns(ConsumerId, St) of
        true -> send_error(maps:get(request_id, Cmd), ?ERROR_CONSUMER_BUSY,
                           <<"seek already in progress">>, St);
        false -> unsubscribe(ConsumerId, maps:get(request_id, Cmd), St)
    end;
dispatch(#{type := unsubscribe} = Cmd, _Tail, St) ->
    unsubscribe(maps:get(consumer_id, Cmd), maps:get(request_id, Cmd), St);
dispatch(#{type := ping}, _Tail, St) ->
    send(pulsar_codec:encode_pong(), St);
dispatch(#{type := pong}, _Tail, St) ->
    {noreply, St};
dispatch(#{type := get_last_message_id} = Cmd, _Tail, St) ->
    ConsumerId = maps:get(consumer_id, Cmd),
    EntryId = case find_consumer(ConsumerId, St) of
                  {ok, Topic, _Sub} ->
                      case consume_allowed(Topic, St) of
                          true -> last_entry_id(destination(Topic), St#st.tenant);
                          false ->
                              deny_consume(Topic, St),
                              -1
                      end;
                  error -> -1
              end,
    Response = pulsar_codec:encode_last_message_id_response(
                 maps:get(request_id, Cmd), EntryId),
    send(Response, St);
dispatch(#{type := seek} = Cmd, _Tail, #st{seek = Pending} = St)
  when Pending =/= undefined ->
    send_error(maps:get(request_id, Cmd), ?ERROR_CONSUMER_BUSY,
               <<"seek already in progress">>, St);
dispatch(#{type := seek} = Cmd, _Tail, St) ->
    ConsumerId = maps:get(consumer_id, Cmd),
    {_Ledger, EntryId} = maps:get(message_id, Cmd),
    case find_consumer(ConsumerId, St) of
        {ok, Topic, Sub} ->
            case consume_allowed(Topic, St) of
                true ->
                    Previous = consumer_registration(ConsumerId, Topic, Sub, St),
                    Pending = {seek_pending, Previous, make_ref()},
                    RequestId = maps:get(request_id, Cmd),
                    Parent = self(),
                    {Worker, Monitor} = spawn_monitor(
                                          fun() ->
                                                  Result = pulsar_subscriptions:seek(
                                                             St#st.tenant, Topic, Sub,
                                                             ConsumerId, EntryId, Previous, Parent),
                                                  Parent ! {seek_result, self(), Result}
                                          end),
                    PendingState = update_consumer_registration(
                                     ConsumerId, Pending, St),
                    {noreply, PendingState#st{seek = {Worker, Monitor, ConsumerId,
                                                       Topic, Sub, Previous, Pending, RequestId}}};
                false ->
                    deny_consume(Topic, St),
                    send_error(maps:get(request_id, Cmd), ?ERROR_AUTHORIZATION,
                               <<"authorization failed">>, St)
            end;
        error ->
            send_error(maps:get(request_id, Cmd), ?ERROR_CONSUMER_NOT_FOUND,
                       <<"unknown consumer">>, St)
    end;
dispatch(#{type := {unknown, Type}}, _Tail, St) ->
    {stop, {unsupported_command, Type}, St};
dispatch(_Other, _Tail, St) ->
    {noreply, St}.

%% S12-B (ADR-032 D7): the CONNECT itself. The credential, when the client
%% offered one, resolves against the shared broker_security identity table (S7)
%% -- the same table MQTT uses. Pulsar's CONNECT carries `auth_method_name' plus
%% an opaque `auth_data'; the `token' method is the bearer shape, and the PLAIN
%% method carries `\0user\0password' inside auth_data.
do_connect(Cmd, St) ->
    case authenticate(Cmd) of
        {ok, Identity} ->
            St1 = St#st{connected = true,
                        client_version = maps:get(client_version, Cmd, <<>>),
                        tenant = maps:get(tenant_id, Identity),
                        principal = maps:get(principal, Identity)},
            %% MQ-17 #10: index this live session so a revocation can evict it,
            %% then re-check to close the revoke-vs-register race window.
            ok = broker_revocation:register_session(St1#st.principal, self()),
            case broker_security:revoked(St1#st.principal) of
                true -> {stop, {authentication_failed, unauthenticated}, St1};
                false ->
                    send(pulsar_codec:encode_connected(?SERVER_VERSION, ?PROTOCOL_VERSION), St1)
            end;
        {error, _} ->
            {stop, {authentication_failed, unauthenticated}, St}
    end.

%% S12-B: the node-level gate, asked once per connection.
admit(#st{admission = Lease} = St) when Lease =/= undefined ->
    {ok, St};
admit(St) ->
    case broker_admission:try_acquire() of
        {rejected, Why} ->
            logger:warning("pulsar: connection refused by admission gate: ~p",
                           [Why]),
            {error, St};
        Lease ->
            {ok, St#st{admission = Lease}}
    end.

%%%_* Produce -------------------------------------------------------------

recreate_producer(Cmd, ProducerId, Topic, Name, St) ->
    Key = producer_key(Topic, Name),
    Previous = maps:get(
                 ProducerId, St#st.producers,
                 maps:get(Key, St#st.producer_history,
                          #{last_sequence_id => -1, last_entry_id => -1,
                            highest_sequence_id => 0, receipts => []})),
    Producer = Previous#{topic => Topic, name => Name},
    Response = pulsar_codec:encode_producer_success(
                 maps:get(request_id, Cmd), Name,
                 maps:get(last_sequence_id, Producer)),
    Producers = maps:put(ProducerId, Producer, St#st.producers),
    History = maps:remove(Key, St#st.producer_history),
    send(Response, St#st{producers = Producers, producer_history = History}).

producer_key(Topic, Name) ->
    {crypto:hash(sha256, Topic), crypto:hash(sha256, Name)}.

handle_send(Cmd, Tail, St) ->
    ProducerId = maps:get(producer_id, Cmd),
    case maps:find(ProducerId, St#st.producers) of
        error ->
            send_error(maps:get(sequence_id, Cmd), ?ERROR_UNKNOWN,
                       <<"unknown producer">>, St);
        {ok, Producer} ->
            produce(Cmd, Tail, ProducerId, Producer, St)
    end.

produce(Cmd, Tail, ProducerId, #{topic := Topic} = Producer, St) ->
    SequenceId = maps:get(sequence_id, Cmd),
    case acl_publish_allowed(Topic, St) of
        false ->
            deny_publish(Topic, St),
            send_error(SequenceId, ?ERROR_AUTHORIZATION,
                       <<"authorization failed">>, St);
        true ->
            case SequenceId =< maps:get(last_sequence_id, Producer) of
                true ->
                    case replay_receipt(Producer, SequenceId) of
                        {ok, EntryId, Highest} ->
                            send(pulsar_codec:encode_send_receipt(
                                   ProducerId, SequenceId, EntryId, Highest), St);
                        error ->
                            send_error(SequenceId, ?ERROR_UNKNOWN,
                                       <<"duplicate receipt is no longer available">>, St)
                    end;
                false ->
                    case pulsar_codec:decode_payload(Tail) of
                        {ok, #{compression := Compression}, _Payload}
                          when Compression =/= 0 ->
                            send_error(SequenceId, ?ERROR_UNSUPPORTED_VERSION,
                                       <<"message compression is not supported">>, St);
                        {ok, Meta, Payload} ->
                            append_send(Cmd, Meta, Payload, ProducerId, Producer, St);
                        {error, _Reason} ->
                            send_error(SequenceId, ?ERROR_UNKNOWN,
                                       <<"bad payload">>, St)
                    end
            end
    end.

append_send(Cmd, Meta, Payload, ProducerId, #{topic := Topic} = Producer, St) ->
    SequenceId = maps:get(sequence_id, Cmd),
    Count = maps:get(num_messages, Cmd),
    case Count > positive_int(max_batch_messages, 10000) of
        true ->
            send_error(SequenceId, ?ERROR_UNSUPPORTED_VERSION,
                       <<"batch message limit exceeded">>, St);
        false ->
            case split_records(Meta, Payload, Count) of
                {error, Reason} ->
                    send_error(SequenceId, ?ERROR_UNKNOWN, reason_bin(Reason), St);
                {ok, Records} ->
                    append_records(Cmd, Topic, Records, ProducerId, Producer, St)
            end
    end.

append_records(Cmd, Topic, Records, ProducerId, Producer, St) ->
    SequenceId = maps:get(sequence_id, Cmd),
    case prepare_records(Records, Topic, St#st.tenant) of
        {ok, Messages} ->
            try broker_queue:append_batch(?PARTITION, Messages, fsync) of
                {ok, [_First | _] = Offsets} when length(Offsets) =:= length(Messages) ->
                    First = hd(Offsets),
                    case topic_count_before(destination(Topic), First) of
                        {ok, Base} ->
                            LastPhysical = lists:last(Offsets),
                            LastEntry = Base + length(Messages) - 1,
                            put({?MODULE, topic_offset, destination(Topic)},
                                {LastPhysical + 1, Base + length(Messages)}),
                            Highest = lists:max(
                                        [SequenceId,
                                         maps:get(highest_sequence_id, Cmd, 0) |
                                         [maps:get(sequence_id, Meta, SequenceId)
                                          || {Meta, _} <- Records]]),
                            Receipts = updated_receipts(
                                         SequenceId, Base, Highest, Records,
                                         maps:get(receipts, Producer, [])),
                            Producer1 = Producer#{last_sequence_id => Highest,
                                                  last_entry_id => LastEntry,
                                                  highest_sequence_id => Highest,
                                                  receipts => Receipts},
                            Producers = maps:put(ProducerId, Producer1, St#st.producers),
                            send(pulsar_codec:encode_send_receipt(
                                   ProducerId, SequenceId, LastEntry, Highest),
                                 St#st{producers = Producers});
                        {error, Reason} ->
                            {stop, {logical_id_unavailable, Reason}, St}
                    end;
                {ok, _} ->
                    send_error(SequenceId, ?ERROR_UNKNOWN,
                               <<"batch append returned invalid offsets">>, St);
                {error, Reason} ->
                    send_error(SequenceId, ?ERROR_UNKNOWN, reason_bin(Reason), St)
            catch
                Class:Reason ->
                    send_error(SequenceId, ?ERROR_UNKNOWN,
                               reason_bin({append_crashed, {Class, Reason}}), St)
            end;
        {error, Reason} ->
            send_error(SequenceId, ?ERROR_UNKNOWN, reason_bin(Reason), St)
    end.

updated_receipts(SequenceId, Base, Highest, Records, Previous) ->
    Items = [{maps:get(sequence_id, Meta, SequenceId), Base + Index, Highest}
             || {{Meta, _}, Index} <- lists:zip(Records,
                                                lists:seq(0, length(Records) - 1))],
    lists:sublist([{SequenceId, Base, Highest} | Items] ++ Previous, 1024).

replay_receipt(Producer, SequenceId) ->
    Receipts = maps:get(receipts, Producer, []),
    case [{Entry, High} || {Seq, Entry, High} <- Receipts, Seq =:= SequenceId] of
        [{EntryId, Highest} | _] -> {ok, EntryId, Highest};
        [] -> error
    end.

%% ACL decision for a produce to `Topic'. Same shape as Kafka's produce gate
%% and the other protocols': authorize/2 with the connection principal and
%% tenant, and the `/`-normalised destination (`pulsar/<topic>', the routing
%% and retention key). Anonymous stays out of the ACL under `allow'/rule-list.
acl_publish_allowed(Topic, #st{principal = Principal, tenant = Tenant}) ->
    broker_security:authorize(
      Principal,
      #{action => publish, tenant_id => Tenant,
        destination => destination(Topic)}) =:= allow.

consume_allowed(Topic, #st{principal = Principal, tenant = Tenant}) ->
    consume_allowed(Topic, Principal, Tenant).

consume_allowed(Topic, Principal, Tenant) ->
    broker_security:authorize(
      Principal,
      #{action => subscribe, tenant_id => Tenant,
        destination => destination(Topic)}) =:= allow.

deny_publish(Topic, St) ->
    broker_metrics:inc(authz_failures),
    logger:warning("pulsar publish not authorized topic=~p principal=~p",
                   [Topic, St#st.principal]),
    ok.

deny_consume(Topic, St) ->
    broker_metrics:inc(authz_failures),
    logger:warning("pulsar consume not authorized topic=~p principal=~p",
                   [Topic, St#st.principal]),
    ok.

%% A SEND with num_messages > 1 carries a batch: each entry is
%% [metadata_size][SingleMessageMetadata][payload].
split_records(Meta, Payload, NumMessages) when is_integer(NumMessages),
                                               NumMessages > 1 ->
    try parse_batch(Meta, Payload, NumMessages, []) of
        {ok, Records} -> {ok, Records};
        {error, _Reason} = Error -> Error
    catch
        _:_ -> {error, invalid_batch}
    end;
split_records(Meta, Payload, 1) ->
    %% Some clients batch even a single message (pulsar-client-go does that by
    %% default): they set `num_messages_in_batch' to 1 and still wrap the
    %% payload in the single-message framing
    %% `[metadata_size][SingleMessageMetadata][payload]'. Storing that wrapper
    %% as the message value makes every other client receive the metadata
    %% bytes as payload. Unwrap only when the framing parses exactly and
    %% consumes the whole payload -- clients that set the count without using
    %% the framing keep sending a bare payload, which must stay untouched.
    case maps:get(num_messages_in_batch, Meta, undefined) of
        1 ->
            case parse_single_batch(Meta, Payload) of
                {ok, [_] = Records} -> {ok, Records};
                _ -> {ok, [{Meta, Payload}]}
            end;
        _ ->
            {ok, [{Meta, Payload}]}
    end;
split_records(_Meta, _Payload, _NumMessages) ->
    {error, invalid_batch}.

parse_single_batch(Meta, Payload) ->
    try parse_batch(Meta, Payload, 1, []) of
        {ok, [_] = Records} -> {ok, Records};
        Other -> Other
    catch
        _:_ -> {error, invalid_batch}
    end.

parse_batch(_Meta, <<>>, 0, Acc) ->
    {ok, lists:reverse(Acc)};
parse_batch(_Meta, _Bin, 0, _Acc) ->
    {error, trailing_batch_data};
parse_batch(Meta, Bin, Remaining, Acc) when Remaining > 0 ->
    case Bin of
        <<MetaSize:32/unsigned, Rest/binary>>
          when MetaSize =< ?MAX_FRAME_SIZE,
               byte_size(Rest) >= MetaSize ->
            <<MetaBin:MetaSize/binary, Tail/binary>> = Rest,
            case pulsar_codec:decode_single_metadata(MetaBin) of
                {error, _Reason} = Error -> Error;
                {ok, Single} ->
                    PayloadSize = maps:get(payload_size, Single, -1),
                    case is_integer(PayloadSize) andalso PayloadSize >= 0 andalso
                         byte_size(Tail) >= PayloadSize of
                        true ->
                            <<Payload:PayloadSize/binary, Rest1/binary>> = Tail,
                            Merged = merge_meta(Meta, Single),
                            parse_batch(Meta, Rest1, Remaining - 1,
                                        [{Merged, Payload} | Acc]);
                        false ->
                            {error, truncated_batch_payload}
                    end
            end;
        _ ->
            {error, truncated_batch_metadata}
    end;
parse_batch(_Meta, _Bin, _Remaining, _Acc) ->
    {error, invalid_batch}.

merge_meta(Meta, Single) ->
    Meta#{properties => maps:get(properties, Single,
                                 maps:get(properties, Meta, [])),
          partition_key => maps:get(partition_key, Single,
                                    maps:get(partition_key, Meta, undefined)),
          partition_key_b64_encoded =>
              maps:get(partition_key_b64_encoded, Single,
                       maps:get(partition_key_b64_encoded, Meta, false)),
          ordering_key => maps:get(ordering_key, Single,
                                   maps:get(ordering_key, Meta, undefined)),
          sequence_id => maps:get(sequence_id, Single,
                                  maps:get(sequence_id, Meta, 0)),
          event_time => maps:get(event_time, Single,
                                 maps:get(event_time, Meta, 0)),
          null_value => maps:get(null_value, Single,
                                 maps:get(null_value, Meta, false))}.

prepare_records(Records, Topic, Tenant) ->
    prepare_records(Records, Topic, Tenant, []).

prepare_records([], _Topic, _Tenant, Acc) ->
    {ok, lists:reverse(Acc)};
prepare_records([{Meta, Payload} | Rest], Topic, Tenant, Acc) ->
    Msg = message_record(Topic, Meta, Payload, Tenant),
    case broker_event:apply_policy(Msg) of
        {ok, Accepted} -> prepare_records(Rest, Topic, Tenant, [Accepted | Acc]);
        {error, Reason} -> {error, {cloudevent_rejected, Reason}}
    end.

message_record(Topic, Meta, Payload, Tenant) ->
    #broker_message{message_id = message_id(),
                    tenant_id = Tenant,
                    destination = destination(Topic),
                    partition_id = ?PARTITION,
                    payload = Payload,
                    payload_encoding = raw,
                    headers = maps:from_list(maps:get(properties, Meta, [])),
                    proto_meta = #{<<"pulsar">> => #{
                                     producer_name => maps:get(producer_name, Meta, <<>>),
                                     sequence_id => maps:get(sequence_id, Meta, 0),
                                     publish_time => maps:get(publish_time, Meta, 0),
                                     partition_key => maps:get(partition_key, Meta, undefined),
                                     partition_key_b64_encoded => maps:get(partition_key_b64_encoded, Meta, false),
                                     event_time => maps:get(event_time, Meta, 0),
                                     ordering_key => maps:get(ordering_key, Meta, undefined),
                                     null_value => maps:get(null_value, Meta, false),
                                     num_messages_in_batch => 1,
                                     uncompressed_size => maps:get(uncompressed_size, Meta, byte_size(Payload)),
                                     compression => maps:get(compression, Meta, 0)}},
                    persistence = durable,
                    reliability = fsync,
                    created_at = created_at(Meta),
                    expires_at = undefined,
                    event = undefined}.

reason_bin(Reason) when is_binary(Reason) -> Reason;
reason_bin(Reason) -> iolist_to_binary(io_lib:format("~p", [Reason])).

created_at(Meta) ->
    case maps:get(publish_time, Meta, 0) of
        0 -> erlang:system_time(millisecond);
        T -> T
    end.

metadata(Msg) ->
    Proto = maps:get(<<"pulsar">>, Msg#broker_message.proto_meta, #{}),
    %% Stored records are already split; a batch count makes clients reparse raw payloads.
    Base = #{producer_name => maps:get(producer_name, Proto, <<"unified-mq">>),
             sequence_id => maps:get(sequence_id, Proto, 0),
             publish_time => Msg#broker_message.created_at,
             properties => maps:to_list(Msg#broker_message.headers),
             event_time => maps:get(event_time, Proto, 0),
             null_value => maps:get(null_value, Proto, false),
             compression => maps:get(compression, Proto, 0),
             uncompressed_size => maps:get(uncompressed_size, Proto,
                                           byte_size(Msg#broker_message.payload))},
    WithKey = case maps:get(partition_key, Proto, undefined) of
                  undefined -> Base;
                  Key -> Base#{partition_key => Key,
                               partition_key_b64_encoded =>
                                   maps:get(partition_key_b64_encoded, Proto, false)}
              end,
    case maps:get(ordering_key, Proto, undefined) of
        undefined -> WithKey;
        OrderingKey -> WithKey#{ordering_key => OrderingKey}
    end.

%%%_* Helpers -------------------------------------------------------------

%% @doc Resolve the CONNECT's credential against the shared broker_security
%% identity table (S7) -- the same table MQTT uses.
%%
%% Pulsar's CONNECT carries `auth_method_name' plus an opaque `auth_data':
%%   * `token' -- auth_data is the bearer secret;
%%   * `plain' -- auth_data is `\0user\0password' (the Pulsar spelling of
%%     SASL PLAIN);
%%   * anything else (including an empty method) -- no credential offered.
%%
%% A client that offers no usable credential stays anonymous unless the
%% deployment requires one.
authenticate(Cmd) ->
    Method = maps:get(auth_method_name, Cmd, <<>>),
    Data = maps:get(auth_data, Cmd, <<>>),
    case {Method, Data} of
        {<<"token">>, Token} when is_binary(Token), Token =/= <<>> ->
            finish(broker_security:authenticate_conn({token, Token}));
        {<<"plain">>, Data} when is_binary(Data) ->
            case binary:split(Data, <<0>>, [global]) of
                [_, <<>>, <<>>] -> anonymous();
                [_, User, Pass] -> finish(broker_security:authenticate_conn({user_pass, User, Pass}));
                _ -> {error, unauthenticated}
            end;
        _ ->
            anonymous()
    end.

anonymous() ->
    case broker_security:auth_required(<<"pulsar">>) of
        true -> {error, unauthenticated};
        false -> {ok, #{principal => undefined, tenant_id => broker_security:default_tenant()}}
    end.

finish({ok, Identity}) -> {ok, Identity};
finish({error, _}) -> {error, unauthenticated}.

find_consumer(ConsumerId, #st{consumers = Consumers}) ->
    case [V || {{Id, _Req}, V} <- maps:to_list(Consumers), Id =:= ConsumerId] of
        [{Topic, Sub, _Registration} | _] -> {ok, Topic, Sub};
        [] -> error
    end.

find_delivery_consumer(ConsumerId, Topic, Sub, Registration,
                       #st{consumers = Consumers}) ->
    case [true || {{Id, _Req}, {T, S, R}} <- maps:to_list(Consumers),
                   Id =:= ConsumerId, T =:= Topic, S =:= Sub,
                   R =:= Registration] of
        [true] -> true;
        [] -> false
    end.

consumer_registration(ConsumerId, Topic, Sub, #st{consumers = Consumers}) ->
    case [Registration || {{Id, _Req}, {T, S, Registration}} <- maps:to_list(Consumers),
                        Id =:= ConsumerId, T =:= Topic, S =:= Sub] of
        [Registration] -> Registration;
        [] -> undefined
    end.

apply_consumer_registration(ConsumerId, Topic, Sub, ExpectedPrevious, Registration,
                            #st{consumers = Consumers} = St) ->
    Consumers1 = maps:map(
                   fun({Id, _Req}, {T, S, Old} = Value) ->
                           case Id =:= ConsumerId andalso T =:= Topic andalso
                                S =:= Sub andalso
                                registration_predecessor(Old, ExpectedPrevious) of
                               true -> {T, S, Registration};
                               false -> Value
                           end
                   end, Consumers),
    St#st{consumers = Consumers1}.

registration_predecessor(Current, Expected) ->
    Current =:= Expected orelse
        case Current of
            {seek_pending, Previous, _Token} -> Previous =:= Expected;
            _ -> false
        end.

update_consumer_registration(ConsumerId, Registration,
                             #st{consumers = Consumers} = St) ->
    Consumers1 = maps:map(
                   fun({Id, _Req}, {Topic, Sub, _Old})
                        when Id =:= ConsumerId -> {Topic, Sub, Registration};
                      (_, Value) -> Value
                   end, Consumers),
    St#st{consumers = Consumers1}.

restore_pending_registration(ConsumerId, Pending, Previous,
                             #st{consumers = Consumers} = St) ->
    Consumers1 = maps:map(
                   fun({Id, _Req}, {Topic, Sub, Registration})
                         when Id =:= ConsumerId, Registration =:= Pending ->
                           {Topic, Sub, Previous};
                      (_, Value) -> Value
                   end, Consumers),
    St#st{consumers = Consumers1}.

update_seek_registrations(Topic, Sub, Registrations,
                          #st{consumers = Consumers} = St) ->
    Consumers1 = maps:map(
                   fun({Id, _Req}, {T, S, _Old} = Value) ->
                           case T =:= Topic andalso S =:= Sub of
                               true ->
                                   case maps:find(Id, Registrations) of
                                       {ok, Registration} -> {T, S, Registration};
                                       error -> Value
                                   end;
                               false -> Value
                           end
                   end, Consumers),
    St#st{consumers = Consumers1}.

%% A successful SEEK detaches the consumer: the registry dropped it and kept
%% the subscription, so the connection must forget it too (its registration is
%% stale and the client is about to resubscribe with the same id).
remove_consumer(ConsumerId, #st{consumers = Consumers} = St) ->
    St#st{consumers = maps:filter(fun({Id, _Req}, _V) -> Id =/= ConsumerId end,
                                  Consumers)}.

unsubscribe(ConsumerId, RequestId, St) ->
    case find_consumer(ConsumerId, St) of
        {ok, Topic, Sub} ->
            case consume_allowed(Topic, St) of
                false ->
                    deny_consume(Topic, St),
                    send_error(RequestId, ?ERROR_AUTHORIZATION,
                               <<"authorization failed">>, St);
                true ->
                    Registration = consumer_registration(ConsumerId, Topic, Sub, St),
                    case pulsar_subscriptions:unsubscribe(
                           St#st.tenant, Topic, Sub, ConsumerId, Registration) of
                        ok ->
                            Consumers = maps:filter(
                                          fun({Id, _Req}, _V) -> Id =/= ConsumerId end,
                                          St#st.consumers),
                            send(pulsar_codec:encode_success(RequestId),
                                 St#st{consumers = Consumers});
                        {error, Code} ->
                            send_error(RequestId, Code, <<"unsubscribe rejected">>, St)
                    end
            end;
        error ->
            send_error(RequestId, ?ERROR_CONSUMER_NOT_FOUND,
                       <<"unknown consumer">>, St)
    end.

close_consumer(ConsumerId, RequestId, St) ->
    case find_consumer(ConsumerId, St) of
        {ok, Topic, Sub} ->
            Registration = consumer_registration(ConsumerId, Topic, Sub, St),
            case pulsar_subscriptions:close_consumer(St#st.tenant, Topic, Sub,
                                                     ConsumerId, Registration, self()) of
                ok ->
                    Consumers = maps:filter(fun({Id, _Req}, _V) -> Id =/= ConsumerId end,
                                            St#st.consumers),
                    send(pulsar_codec:encode_success(RequestId),
                         St#st{consumers = Consumers});
                {error, Code} ->
                    send_error(RequestId, Code, <<"close consumer rejected">>, St)
            end;
        error ->
            send_error(RequestId, ?ERROR_CONSUMER_NOT_FOUND,
                       <<"unknown consumer">>, St)
    end.

send_error(RequestId, Code, Message, St) ->
    send(pulsar_codec:encode_error(RequestId, Code, Message), St).

send(Bin, #st{transport = T, socket = S} = St) ->
    case T:send(S, Bin) of
        ok -> {noreply, St};
        {error, Reason} -> {stop, {socket_error, Reason}, St}
    end.

broker_url(#st{port = Port, transport = ranch_ssl}) ->
    broker_url(<<"pulsar+ssl://">>, Port);
broker_url(#st{port = Port}) ->
    broker_url(<<"pulsar://">>, Port).

broker_url(Scheme, Port) ->
    Host = application:get_env(broker_proto_pulsar, advertised_host, ?DEFAULT_HOST),
    iolist_to_binary([Scheme, Host, <<":">>, integer_to_binary(Port)]).

positive_int(Key, Default) ->
    case application:get_env(broker_proto_pulsar, Key, Default) of
        Value when is_integer(Value), Value > 0 -> Value;
        _ -> Default
    end.

producer_name(ProducerId) ->
    iolist_to_binary([<<"producer-">>, integer_to_binary(ProducerId)]).

destination(Topic) ->
    <<"pulsar/", Topic/binary>>.

message_id() ->
    Unique = erlang:unique_integer([positive, monotonic]),
    iolist_to_binary(io_lib:format("pulsar-~p-~p", [erlang:system_time(microsecond),
                                                    Unique])).

%% The cached physical frontier keeps each SEND incremental rather than rescanning the partition.
topic_count_before(Destination, Offset) ->
    CacheKey = {?MODULE, topic_offset, Destination},
    Start = case get(CacheKey) of
                undefined -> {0, 0};
                {CachedFrom, CachedCount} when CachedFrom =< Offset ->
                    {CachedFrom, CachedCount};
                _ -> return
            end,
    case Start of
        return -> {error, stale_topic_offset};
        {From, Count} ->
            case count_page(From, Offset, Destination, Count) of
                {ok, Total} ->
                    put(CacheKey, {Offset, Total}),
                    {ok, Total};
                {error, _} = Error -> Error
            end
    end.

last_entry_id(Destination, Tenant) ->
    case high_watermark() of
        {ok, High} ->
            case count_last_page(0, High, Destination, Tenant, 0, -1) of
                {ok, Last} -> Last;
                {error, _} -> -1
            end;
        {error, _} -> -1
    end.

%% Return the last destination-wide B belonging to Tenant. Unlike Produce's
%% base receipt, this is a tenant-filtered last-id query, never count - 1.
count_last_page(0, High, _Destination, _Tenant, _Index, Last) when High =< 1 ->
    {ok, Last};
count_last_page(From, High, _Destination, _Tenant, _Index, Last) when From >= High ->
    {ok, Last};
count_last_page(From, High, Destination, Tenant, Index, Last) ->
    try broker_queue:read_from(?PARTITION, From, 128) of
        {ok, [], _Next} ->
            {error, missing_offset};
        {ok, [{First, _} | _] = Page, Next}
          when First =:= From orelse (From =:= 0 andalso First =:= 1) ->
            {Index1, Last1} =
                lists:foldl(
                  fun({_Abs, #broker_message{destination = D, tenant_id = T}},
                      {I, L}) when D =:= Destination ->
                          case T =:= Tenant of
                              true -> {I + 1, I};
                              false -> {I + 1, L}
                          end;
                     (_, Acc) -> Acc
                  end, {Index, Last}, Page),
            From1 = case Next > From of true -> Next; false -> From + length(Page) end,
            count_last_page(From1, High, Destination, Tenant, Index1, Last1);
        {ok, _Page, _Next} ->
            {error, missing_offset};
        {error, _} = Error -> Error
    catch
        Class:Reason -> {error, {read_crashed, Class, Reason}}
    end.

high_watermark() ->
    case broker_queue:watermarks(?PARTITION) of
        {ok, _Committed, High} -> {ok, High};
        {error, _} = Error -> Error
    end.

count_page(0, High, _Destination, Acc) when High =< 1 ->
    {ok, Acc};
count_page(From, High, _Destination, Acc) when From >= High ->
    {ok, Acc};
count_page(From, High, Destination, Acc) ->
    try broker_queue:read_from(?PARTITION, From, 128) of
        {ok, [], _Next} ->
            {error, missing_offset};
        {ok, [{First, _} | _] = Page, Next}
          when First =:= From orelse (From =:= 0 andalso First =:= 1) ->
            Bounded = [{Abs, Msg} || {Abs, Msg} <- Page, Abs < High],
            Acc1 = Acc + length([ok || {_Abs, #broker_message{destination = D}} <- Bounded,
                                        D =:= Destination]),
            From1 = case min(Next, High) > From of
                        true -> min(Next, High);
                        false -> From + 1
                    end,
            count_page(From1, High, Destination, Acc1);
        {ok, _Page, _Next} ->
            {error, missing_offset};
        {error, _} = Error -> Error
    catch
        Class:Reason -> {error, {read_crashed, Class, Reason}}
    end.


seek_owns(ConsumerId, #st{seek = {_Worker, _Monitor, Id, _Topic, _Sub,
                                  _Previous, _Pending, _Request}}) -> Id =:= ConsumerId;
seek_owns(_ConsumerId, _St) -> false.

registration_removed(ConsumerId, Registration, Registrations) ->
    Expected = maps:get(ConsumerId, Registrations, undefined),
    Expected =:= Registration orelse
        case Registration of
            {seek_pending, Previous, _Token} -> Expected =:= Previous;
            _ -> false
        end.

cancel_pending_seek(Topic, Sub, Registrations,
                    #st{seek = {Worker, Monitor, ConsumerId, T, S, _Previous,
                                _Pending, _Request}} = St)
  when T =:= Topic, S =:= Sub ->
    case registration_removed(ConsumerId,
                              consumer_registration(ConsumerId, Topic, Sub, St),
                              Registrations) of
        true ->
            demonitor_seek_worker(Monitor),
            exit(Worker, kill),
            {St#st{seek = undefined}, _Request};
        false -> {St, undefined}
    end;
cancel_pending_seek(_Topic, _Sub, _Registrations, St) -> {St, undefined}.
