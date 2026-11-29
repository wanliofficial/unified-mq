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

-record(st, {ref :: term(),
             transport :: module() | undefined,
             socket :: term() | undefined,
             connected = false :: boolean(),
             client_version = <<>> :: binary(),
             tenant = ?TENANT :: binary(),
             principal = undefined :: binary() | undefined,
             producers = #{} :: #{integer() => binary()},
             consumers = #{} :: #{{integer(), integer()} => {binary(), binary()}},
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
    {ok, #st{ref = Ref, transport = Transport, port = ranch:get_port(Ref),
             counted = broker_metrics:connection_opened()}}.

terminate(_Reason, #st{consumers = Consumers, counted = Counted} = St) ->
    ok = broker_metrics:connection_closed(Counted),
    ok = broker_admission:release(St#st.admission),
    maps:foreach(fun({Topic, Sub}, ConsumerId) ->
                         _ = try
                             pulsar_subscriptions:close_consumer(
                               St#st.tenant, Topic, Sub, ConsumerId)
                         catch
                             _:_ -> ok
                         end
                 end, Consumers),
    ok.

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
    case Transport:setopts(Socket, [{packet, 4}]) of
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
handle_info({pulsar_deliver, ConsumerId, Topic, Sub, Registration, EntryId, Msg}, St) ->
    %% Authorization and cursor mutation are one registry-side decision. A
    %% second check here could drop an already-reserved record after revocation.
    case find_delivery_consumer(ConsumerId, Topic, Sub, Registration, St) of
        false ->
            {noreply, St};
        true ->
            {Command, Payload} =
                pulsar_codec:encode_message(ConsumerId, EntryId,
                                            Msg#broker_message.payload),
            Metadata = pulsar_codec:encode_message_metadata(metadata(Msg)),
            Frame = pulsar_codec:encode_payload_frame(Command, Metadata, Payload),
            send(Frame, St)
    end;
handle_info(_Other, St) ->
    {noreply, St}.

code_change(_OldVsn, St, _Extra) ->
    {ok, St}.

%%%_* Input ---------------------------------------------------------------

on_frame(Frame, St) ->
    case pulsar_codec:decode_frame(Frame) of
        {ok, Command, Tail} ->
            Result = case Command of
                         #{type := connect} -> dispatch(Command, Tail, St);
                         _ when St#st.connected =:= false ->
                             require_connect(Command, St);
                         _ -> dispatch(Command, Tail, St)
                     end,
            case Result of
                {noreply, St1} -> rearm(St1);
                Other -> Other
            end;
        more ->
            rearm(St)
    end.

rearm(St) ->
    case set_active(St) of
        ok -> {noreply, St};
        {error, Reason} -> {stop, {socket_error, Reason}, St}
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
    case consume_allowed(maps:get(topic, Cmd), St) of
        true ->
            Response = pulsar_codec:encode_partitioned_metadata_response(
                         maps:get(request_id, Cmd), 0),
            send(Response, St);
        false ->
            deny_consume(maps:get(topic, Cmd), St),
            send_error(maps:get(request_id, Cmd), ?ERROR_AUTHORIZATION,
                       <<"authorization failed">>, St)
    end;
dispatch(#{type := lookup} = Cmd, _Tail, St) ->
    case consume_allowed(maps:get(topic, Cmd), St) of
        true ->
            Url = broker_url(St),
            Response = pulsar_codec:encode_lookup_response(
                         maps:get(request_id, Cmd), Url, true),
            send(Response, St);
        false ->
            deny_consume(maps:get(topic, Cmd), St),
            send_error(maps:get(request_id, Cmd), ?ERROR_AUTHORIZATION,
                       <<"authorization failed">>, St)
    end;
dispatch(#{type := producer} = Cmd, _Tail, St) ->
    Topic = maps:get(topic, Cmd),
    ProducerId = maps:get(producer_id, Cmd),
    Name = case maps:get(producer_name, Cmd) of
               <<>> -> producer_name(ProducerId);
               N -> N
           end,
    Response = pulsar_codec:encode_producer_success(
                 maps:get(request_id, Cmd), Name, -1),
    Producers = maps:put(ProducerId, Topic, St#st.producers),
    send(Response, St#st{producers = Producers});
dispatch(#{type := send} = Cmd, Tail, St) ->
    handle_send(Cmd, Tail, St);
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
            case consume_allowed(Topic, St) of
                false ->
                    deny_consume(Topic, St),
                    send_error(RequestId, ?ERROR_AUTHORIZATION,
                               <<"authorization failed">>, St);
                true ->
                    Authorize = fun() -> consume_allowed(Topic, St) end,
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
    end;
dispatch(#{type := flow} = Cmd, _Tail, St) ->
    ConsumerId = maps:get(consumer_id, Cmd),
    case find_consumer(ConsumerId, St) of
        {ok, Topic, Sub} ->
            case consume_allowed(Topic, St) of
                true ->
                    case pulsar_subscriptions:flow(St#st.tenant, Topic, Sub,
                                                   ConsumerId, maps:get(permits, Cmd)) of
                        ok -> ok;
                        {error, 4} -> deny_consume(Topic, St)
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
            case pulsar_subscriptions:ack(St#st.tenant, Topic, Sub, ConsumerId,
                                          maps:get(ack_type, Cmd), Offsets) of
                ok when RequestId =:= 0 ->
                    {noreply, St};
                ok ->
                    send(pulsar_codec:encode_ack_response(ConsumerId, RequestId), St);
                {error, Code} ->
                    send_error(RequestId, Code, <<"ack rejected">>, St)
            end;
        error ->
            send_error(RequestId, ?ERROR_CONSUMER_NOT_FOUND,
                       <<"unknown consumer">>, St)
    end;
dispatch(#{type := close_producer} = Cmd, _Tail, St) ->
    ProducerId = maps:get(producer_id, Cmd),
    Producers = maps:remove(ProducerId, St#st.producers),
    send(pulsar_codec:encode_success(maps:get(request_id, Cmd)),
         St#st{producers = Producers});
dispatch(#{type := close_consumer} = Cmd, _Tail, St) ->
    close_consumer(maps:get(consumer_id, Cmd), maps:get(request_id, Cmd), St);
dispatch(#{type := unsubscribe} = Cmd, _Tail, St) ->
    RequestId = maps:get(request_id, Cmd),
    case close_consumer(maps:get(consumer_id, Cmd), RequestId, St) of
        {noreply, St1} ->
            send(pulsar_codec:encode_success(RequestId), St1);
        Other ->
            Other
    end;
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
dispatch(#{type := seek} = Cmd, _Tail, St) ->
    ConsumerId = maps:get(consumer_id, Cmd),
    {_Ledger, EntryId} = maps:get(message_id, Cmd),
    case find_consumer(ConsumerId, St) of
        {ok, Topic, Sub} ->
            case consume_allowed(Topic, St) of
                true ->
                    case pulsar_subscriptions:seek(St#st.tenant, Topic, Sub,
                                                   ConsumerId, EntryId) of
                        ok ->
                            send(pulsar_codec:encode_success(maps:get(request_id, Cmd)), St);
                        {error, 4} ->
                            deny_consume(Topic, St),
                            send_error(maps:get(request_id, Cmd), ?ERROR_AUTHORIZATION,
                                       <<"authorization failed">>, St)
                    end;
                false ->
                    deny_consume(Topic, St),
                    send_error(maps:get(request_id, Cmd), ?ERROR_AUTHORIZATION,
                               <<"authorization failed">>, St)
            end;
        error ->
            send(pulsar_codec:encode_success(maps:get(request_id, Cmd)), St)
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
            send(pulsar_codec:encode_connected(?SERVER_VERSION, ?PROTOCOL_VERSION), St1);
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

handle_send(Cmd, Tail, St) ->
    ProducerId = maps:get(producer_id, Cmd),
    case maps:find(ProducerId, St#st.producers) of
        error ->
            send_error(maps:get(sequence_id, Cmd), ?ERROR_UNKNOWN,
                       <<"unknown producer">>, St);
        {ok, Topic} ->
            %% ACL gate on the topic a message would be published to. The
            %% destination is the same `pulsar/<topic>' form the message is
            %% stored and fetched under; the tenant is the connection's own
            %% (set from its auth identity at CONNECT, or the default tenant
            %% when anonymous). A denied produce is refused with the Pulsar
            %% wire protocol's own authorization-failure code 4
            %% (AuthorizationError) for the message's sequence id, exactly as
            %% a real broker answers it -- nothing is appended. An anonymous
            %% connection (principal `undefined') stays out of the ACL under
            %% `allow' and rule-list postures and is refused only under `deny',
            %% identical to NATS/CoAP/Kafka.
            case acl_publish_allowed(Topic, St) of
                false ->
                    broker_metrics:inc(authz_failures),
                    logger:warning("pulsar produce not authorized topic=~p "
                                   "principal=~p", [Topic, St#st.principal]),
                    send_error(maps:get(sequence_id, Cmd), ?ERROR_AUTHORIZATION,
                               <<"authorization failed">>, St);
                true ->
                    case pulsar_codec:decode_payload(Tail) of
                        {ok, Meta, Payload} ->
                            Records = split_records(Meta, Payload,
                                                    maps:get(num_messages, Cmd)),
                            Base = topic_count(destination(Topic)),
                            Results = lists:map(
                                        fun({Index, Record}) ->
                                                append_record(Topic, Base + Index, Record,
                                                              St#st.tenant)
                                        end,
                                        lists:zip(lists:seq(0, length(Records) - 1),
                                                  Records)),
                            case first_error(Results) of
                                ok ->
                                    Receipt = pulsar_codec:encode_send_receipt(
                                                ProducerId,
                                                maps:get(sequence_id, Cmd),
                                                Base,
                                                maps:get(highest_sequence_id, Cmd, 0)),
                                    send(Receipt, St);
                                {error, {cloudevent_rejected, Reason}} ->
                                    send_error(maps:get(sequence_id, Cmd), ?ERROR_UNKNOWN,
                                               reason_bin(Reason), St);
                                {error, Reason} ->
                                    send_error(maps:get(sequence_id, Cmd), ?ERROR_UNKNOWN,
                                               reason_bin(Reason), St)
                            end;
                        {error, _Reason} ->
                            send_error(maps:get(sequence_id, Cmd), ?ERROR_UNKNOWN,
                                       <<"bad payload">>, St)
                    end
            end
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
    broker_security:authorize(
      Principal,
      #{action => subscribe, tenant_id => Tenant,
        destination => destination(Topic)}) =:= allow.

deny_consume(Topic, St) ->
    broker_metrics:inc(authz_failures),
    logger:warning("pulsar consume not authorized topic=~p principal=~p",
                   [Topic, St#st.principal]),
    ok.

%% A SEND with num_messages > 1 carries a batch: each entry is
%% [metadata_size][SingleMessageMetadata][payload].
split_records(Meta, Payload, NumMessages) when NumMessages > 1 ->
    parse_batch(Meta, Payload, NumMessages, []);
split_records(Meta, Payload, _NumMessages) ->
    [{Meta, Payload}].

parse_batch(_Meta, <<>>, _Remaining, Acc) ->
    lists:reverse(Acc);
parse_batch(Meta, Bin, Remaining, Acc) when Remaining > 0 ->
    case Bin of
        <<MetaSize:32/signed, Rest/binary>> when byte_size(Rest) >= MetaSize ->
            <<MetaBin:MetaSize/binary, Tail/binary>> = Rest,
            Single = pulsar_codec:decode_single_metadata(MetaBin),
            PayloadSize = maps:get(payload_size, Single),
            case Tail of
                <<Payload:PayloadSize/binary, Rest1/binary>> ->
                    Merged = merge_meta(Meta, Single),
                    parse_batch(Meta, Rest1, Remaining - 1,
                                [{Merged, Payload} | Acc]);
                _ ->
                    lists:reverse(Acc)
            end;
        _ ->
            lists:reverse(Acc)
    end;
parse_batch(_Meta, _Bin, _Remaining, Acc) ->
    lists:reverse(Acc).

merge_meta(Meta, Single) ->
    Meta#{properties => maps:get(properties, Single,
                                 maps:get(properties, Meta, [])),
          partition_key => maps:get(partition_key, Single,
                                    maps:get(partition_key, Meta, undefined)),
          sequence_id => maps:get(sequence_id, Single,
                                  maps:get(sequence_id, Meta, 0)),
          event_time => maps:get(event_time, Single,
                                 maps:get(event_time, Meta, 0)),
          null_value => maps:get(null_value, Single,
                                 maps:get(null_value, Meta, false))}.

append_record(Topic, EntryId, {Meta, Payload}, Tenant) ->
    _ = EntryId,
    Msg = #broker_message{message_id = message_id(),
                          tenant_id = Tenant,
                          destination = destination(Topic),
                          partition_id = ?PARTITION,
                          payload = Payload,
                          payload_encoding = raw,
                          headers = maps:from_list(maps:get(properties, Meta, [])),
                          proto_meta = #{<<"pulsar">> => #{producer_name => maps:get(producer_name, Meta, <<>>),
                                                           sequence_id => maps:get(sequence_id, Meta, 0),
                                                           publish_time => maps:get(publish_time, Meta, 0),
                                                           partition_key => maps:get(partition_key, Meta, undefined)}},
                          persistence = durable,
                          reliability = fsync,
                          created_at = created_at(Meta),
                          expires_at = undefined,
                          event = undefined},
    case broker_event:apply_policy(Msg) of
        {ok, Accepted} ->
            try broker_queue:append(?PARTITION, Accepted, fsync) of
                {ok, _Offset} -> ok;
                {error, Reason} -> {error, Reason}
            catch
                Class:Reason -> {error, {append_crashed, {Class, Reason}}}
            end;
        {error, Reason} ->
            {error, {cloudevent_rejected, Reason}}
    end.

first_error([]) -> ok;
first_error([ok | Rest]) -> first_error(Rest);
first_error([{error, _} = Error | _]) -> Error.

reason_bin(Reason) when is_binary(Reason) -> Reason;
reason_bin(Reason) -> iolist_to_binary(io_lib:format("~p", [Reason])).

created_at(Meta) ->
    case maps:get(publish_time, Meta, 0) of
        0 -> erlang:system_time(millisecond);
        T -> T
    end.

metadata(Msg) ->
    Proto = maps:get(<<"pulsar">>, Msg#broker_message.proto_meta, #{}),
    Base = #{producer_name => maps:get(producer_name, Proto, <<"unified-mq">>),
             sequence_id => maps:get(sequence_id, Proto, 0),
             publish_time => Msg#broker_message.created_at,
             properties => maps:to_list(Msg#broker_message.headers),
             uncompressed_size => byte_size(Msg#broker_message.payload)},
    case maps:get(partition_key, Proto, undefined) of
        undefined -> Base;
        Key -> Base#{partition_key => Key}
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

close_consumer(ConsumerId, RequestId, St) ->
    case find_consumer(ConsumerId, St) of
        {ok, Topic, Sub} ->
            _ = pulsar_subscriptions:close_consumer(St#st.tenant, Topic, Sub,
                                                    ConsumerId),
            Consumers = maps:filter(fun({Id, _Req}, _V) -> Id =/= ConsumerId end,
                                    St#st.consumers),
            send(pulsar_codec:encode_success(RequestId),
                 St#st{consumers = Consumers});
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

broker_url(#st{port = Port}) ->
    Host = application:get_env(broker_proto_pulsar, advertised_host, ?DEFAULT_HOST),
    iolist_to_binary([<<"pulsar://">>, Host, <<":">>,
                      integer_to_binary(Port)]).

producer_name(ProducerId) ->
    iolist_to_binary([<<"producer-">>, integer_to_binary(ProducerId)]).

destination(Topic) ->
    <<"pulsar/", Topic/binary>>.

message_id() ->
    Unique = erlang:unique_integer([positive, monotonic]),
    iolist_to_binary(io_lib:format("pulsar-~p-~p", [erlang:system_time(microsecond),
                                                    Unique])).

topic_count(Destination) ->
    count_page(0, high_watermark(), Destination, 0).

last_entry_id(Destination, Tenant) ->
    case count_last_page(0, high_watermark(), Destination, Tenant, 0, -1) of
        -1 -> -1;
        Last -> Last
    end.

%% Return the last destination-wide B belonging to Tenant. Unlike Produce's
%% base receipt, this is a tenant-filtered last-id query, never count - 1.
count_last_page(From, High, _Destination, _Tenant, _Index, Last) when From >= High ->
    Last;
count_last_page(From, High, Destination, Tenant, Index, Last) ->
    try broker_queue:read_from(?PARTITION, From, 128) of
        {ok, [], _Next} ->
            Last;
        {ok, Page, Next} ->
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
        {error, _} ->
            Last
    catch
        _:_ -> Last
    end.

high_watermark() ->
    case broker_queue:watermarks(?PARTITION) of
        {ok, _Committed, High} -> High;
        {error, _} -> 0
    end.

count_page(From, High, _Destination, Acc) when From >= High ->
    Acc;
count_page(From, High, Destination, Acc) ->
    try broker_queue:read_from(?PARTITION, From, 128) of
        {ok, [], _Next} ->
            Acc;
        {ok, Page, Next} ->
            Acc1 = Acc + length([ok || {_Abs, #broker_message{destination = D}} <- Page,
                                        D =:= Destination]),
            From1 = case Next > From of true -> Next; false -> From + length(Page) end,
            count_page(From1, High, Destination, Acc1);
        {error, _} ->
            Acc
    catch
        _:_ -> Acc
    end.
