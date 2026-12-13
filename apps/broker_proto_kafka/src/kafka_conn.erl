%% @doc Kafka protocol connection (S5, README §11.1).
%%
%% Implements the subset the official `kafka-clients' 3.7.1 producer and
%% consumer need: ApiVersions, Metadata, Produce, Fetch, ListOffsets,
%% FindCoordinator, JoinGroup, SyncGroup, Heartbeat, OffsetCommit,
%% OffsetFetch, LeaveGroup and InitProducerId. Messages still travel the
%% broker's normal path: `broker_queue' (fsync) plus a `broker_subscription'
%% wake-up for anyone else subscribed to the topic, so a Kafka publish is
%% visible to MQTT/AMQP/NATS subscribers and vice versa.
%%
%% Topic model: a Kafka topic `t' is the destination `kafka/t'. The broker's
%% partition set is exposed as the topic's partitions, so Produce(partition p)
%% appends to broker partition p and Fetch(partition p) reads broker partition
%% p. Consumer groups follow Kafka's own model (client-managed offsets,
%% `kafka_group' coordinator) rather than the broker's ack cursors.
%%
%% Version posture (documented in `docs/protocol-compatibility.md' §4.8):
%% every API advertises one exact non-flexible version, the last one before
%% the flexible encoding. Only ApiVersions v3 is flexible, as clients send it
%% before negotiating.
%%
%% Error posture for the unimplemented halves (remediation K-01..K-04,
%% 2026-12-11): gzip-compressed RecordBatches are decoded and stored as plain
%% records (other codecs answer UNSUPPORTED_COMPRESSION_TYPE 76), a non-null
%% transactional id answers INVALID_TXN_STATE 48 on both InitProducerId and
%% Produce, a Fetch offset outside `[0, log end]' answers OFFSET_OUT_OF_RANGE
%% 1, and ListOffsets implements `-3' (max timestamp) and positive timestamps
%% instead of always returning the log end.
-module(kafka_conn).

-behaviour(gen_server).

-export([start_link/3]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2,
         code_change/3]).

-include_lib("broker_core/include/broker_message.hrl").
-include_lib("broker_router/include/broker_router.hrl").

-define(NODE_ID, 1).
-define(HOST, <<"127.0.0.1">>).

%% API keys.
-define(PRODUCE, 0).
-define(FETCH, 1).
-define(LIST_OFFSETS, 2).
-define(METADATA, 3).
-define(OFFSET_COMMIT, 8).
-define(OFFSET_FETCH, 9).
-define(FIND_COORDINATOR, 10).
-define(JOIN_GROUP, 11).
-define(HEARTBEAT, 12).
-define(LEAVE_GROUP, 13).
-define(SYNC_GROUP, 14).
-define(API_VERSIONS, 18).
-define(INIT_PRODUCER_ID, 22).
-define(SASL_HANDSHAKE, 17).
-define(SASL_AUTHENTICATE, 36).
-define(DELETE_RECORDS, 21).
%% K-11 admin surface: group introspection, config describe and the
%% write-class Admin APIs.
-define(DESCRIBE_GROUPS, 15).
-define(LIST_GROUPS, 16).
-define(DESCRIBE_CONFIGS, 32).
-define(CREATE_TOPICS, 19).
-define(DELETE_TOPICS, 20).
-define(ALTER_CONFIGS, 33).
-define(CREATE_PARTITIONS, 37).
-define(DELETE_GROUPS, 42).

%% K-07: upper bound on a parked Fetch. A client may ask for any `max_wait';
%% the connection (and every request queued behind it) stays occupied for at
%% most this long.
-define(FETCH_MAX_WAIT_MS, 30000).

%% K-15 (KIP-227): Fetch session epochs and the two session errors. INITIAL is
%% the epoch of the request that starts a session; FINAL means "no session"
%% (and, with a non-zero id, closes it). The broker expects each incremental
%% request one epoch past the last one it accepted.
-define(FETCH_INITIAL_EPOCH, 0).
-define(FETCH_FINAL_EPOCH, -1).
-define(FETCH_SESSION_ID_NOT_FOUND, 70).
-define(INVALID_FETCH_SESSION_EPOCH, 71).
%% One connection's session can add at most this many partitions. Past the cap
%% the broker answers sessionless (the client then sends full requests), so
%% memory stays bounded without ever answering a wrong partition set.
-define(DEFAULT_MAX_FETCH_SESSION_PARTITIONS, 10000).

%% K-10: same bound for the one admin call that may wait on a cold index.
-define(ADMIN_MAX_WAIT_MS, 30000).

%% Advertised versions: exactly what this module implements.
%% Advertised `{ApiKey, MinVersion, MaxVersion}'. Every range is the honest set
%% of versions this adapter actually dispatches: advertising `min = 0' for a
%% single-version API (the old shape) made clients negotiate versions the
%% adapter then closed the connection over.
-define(SUPPORTED,
        [{?PRODUCE, 7, 8}, {?FETCH, 11, 11}, {?LIST_OFFSETS, 5, 5},
         {?METADATA, 7, 8}, {?OFFSET_COMMIT, 7, 7}, {?OFFSET_FETCH, 5, 5},
         {?FIND_COORDINATOR, 2, 2}, {?JOIN_GROUP, 5, 5},
         {?HEARTBEAT, 3, 3}, {?LEAVE_GROUP, 2, 3}, {?SYNC_GROUP, 3, 3},
         {?INIT_PRODUCER_ID, 0, 0},
         {?DELETE_RECORDS, 2, 2},
         %% K-11 increment 1: read-only admin. The versions are the last
         %% non-flexible ones, per the module's version posture.
         {?DESCRIBE_GROUPS, 4, 4}, {?LIST_GROUPS, 2, 2},
         {?DESCRIBE_CONFIGS, 1, 1},
         %% K-11 increment 2: write-class admin. Each is v0 (the last
         %% non-flexible version) for the reasons documented per handler.
         {?CREATE_TOPICS, 0, 0}, {?DELETE_TOPICS, 0, 0},
         {?CREATE_PARTITIONS, 0, 0}, {?DELETE_GROUPS, 0, 0},
         {?ALTER_CONFIGS, 0, 0},
         {?SASL_HANDSHAKE, 1, 1}, {?SASL_AUTHENTICATE, 1, 1}]).

-record(st, {
    ref :: term(),
    transport :: module() | undefined,
    socket :: term() | undefined,
    buffer = <<>> :: binary(),
    client_id :: binary() | undefined,
    tenant = <<"t0">> :: binary(),
    principal = undefined :: binary() | undefined,
    %% Kafka's SASL is a two-step exchange the client starts before anything
    %% else: SaslHandshake names the mechanism, SaslAuthenticate carries the
    %% credentials.  `sasl_done' records whether that exchange succeeded.
    sasl_done = false :: boolean(),
    port = 0 :: inet:port_number(),
    groups = #{} :: #{binary() => binary()},   % group => member id
    pending_sync = #{} :: #{{binary(), binary(), binary(), integer()} => integer()},
    producer_id = 1 :: integer(),
    %% K-05 idempotent-producer state, per `{ProducerId, Topic, Partition}'
    %% (a broker partition is shared by every topic here, so Kafka's
    %% per-topic-partition key needs the topic too). Only the last few batch
    %% sequence ranges are kept, which is all a retry can ever ask about.
    producers = #{} :: #{{integer(), binary(), integer()} => map()},
    %% K-07 delayed Fetch. A Fetch that cannot meet `min_bytes' right away
    %% parks here; the socket stops being read (no further requests are
    %% dispatched) so the response order stays the request order, and a
    %% wake-up subscription or the deadline resumes it.
    pending_fetch = undefined :: undefined | map(),
    %% K-15 incremental fetch session. At most one per connection (Kafka's
    %% session is a property of the connection). Stores the id, the last epoch
    %% the client used, and the `{Topic, Partition} => {FetchOffset, MaxBytes}'
    %% set the client asked for; incremental requests carry only the delta.
    fetch_session = undefined :: undefined | map(),
    %% K-07 wake-up subscription shared by every parked Fetch on this
    %% connection: one client id, one router filter per destination fetched.
    fetch_watch = undefined :: undefined | map(),
    %% S12-B (ADR-032 D7): whether this connection holds a row in
    %% `connections_current'. Metrics may be off, in which case nothing was
    %% added and `connection_closed/1' must not subtract.
    counted = false :: boolean(),
    %% S12-B: node-level admission lease, taken on ApiVersions (the first request
    %% a Kafka client sends, and so the first point a response frame is legal),
    %% released in `terminate/2'.
    admission = undefined :: undefined | broker_admission:lease()
}).

%%%_* Lifecycle ------------------------------------------------------------

start_link(Ref, Transport, Opts) ->
    gen_server:start_link(?MODULE, {Ref, Transport, Opts}, []).

init({Ref, Transport, _Opts}) ->
    {ok, #st{ref = Ref, transport = Transport, port = ranch:get_port(Ref),
             counted = broker_metrics:connection_opened()}}.

terminate(_Reason, #st{groups = Groups, counted = Counted} = St) ->
    release_fetch(St),
    ok = broker_metrics:connection_closed(Counted),
    ok = broker_admission:release(St#st.admission),
    %% MQ-17 #10: drop this session from the revocation index on every ending.
    %% Total, so the pre-auth paths (`principal = undefined') are a no-op.
    _ = broker_revocation:unregister_session(St#st.principal, self()),
    maps:foreach(fun(Group, MemberId) ->
                         _ = try
                             kafka_group:close_member(St#st.tenant, Group, MemberId)
                         catch
                             _:_ -> ok
                         end
                 end, Groups),
    ok.

%%%_* gen_server ---------------------------------------------------------

handle_call(_Req, _From, St) ->
    {reply, {error, unsupported}, St}.

handle_cast(_Msg, St) ->
    {noreply, St}.

handle_info({handshake, _Ref, Transport, Socket, _Timeout}, St) ->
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
handle_info({kafka_sync_result, {Tenant, Group}, Generation, MemberId, Result},
            #st{tenant = Tenant, pending_sync = Pending} = St) ->
    Key = {Tenant, Group, MemberId, Generation},
    case maps:take(Key, Pending) of
        {Corr, Rest} ->
            {noreply, St1} = send_response(Corr, sync_result_body(Result), St),
            {noreply, St1#st{pending_sync = Rest}};
        error ->
            {noreply, St}
    end;
handle_info({broker_deliver, ClientId, _QoS, _Refs, _Delivery},
            #st{pending_fetch = #{client_id := ClientId}} = St) ->
    %% K-07: a record landed on a destination this connection is parked on.
    %% Re-evaluate; a parked Fetch stays parked when it still cannot meet
    %% `min_bytes', with its original deadline.
    wake_fetch(St);
handle_info({fetch_timeout, ClientId},
            #st{pending_fetch = #{client_id := ClientId}} = St) ->
    %% K-07: `max_wait' expired. Answer with whatever is in the log.
    wake_fetch(St);
handle_info(broker_revocation_evict, St) ->
    %% MQ-17 #10: the revoked principal names this session. There is no
    %% close-frame stage in the Kafka protocol here; stop and let ranch close
    %% the socket (same as a normal end).
    {stop, normal, St};
handle_info(_Other, St) ->
    {noreply, St}.

code_change(_OldVsn, St, _Extra) -> {ok, St}.

%%%_* Input ---------------------------------------------------------------

on_data(Data, St) ->
    case parse(<<(St#st.buffer)/binary, Data/binary>>, St#st{buffer = <<>>}) of
        {noreply, St1} -> rearm(St1);
        {parked, St1} ->
            %% K-07: do not rearm -- the socket stays passive, so a later
            %% request cannot overtake the parked Fetch response.
            {noreply, St1};
        Other -> Other
    end.

rearm(St) ->
    case set_active(St) of
        ok -> {noreply, St};
        {error, Reason} -> {stop, {socket_error, Reason}, St}
    end.

parse(<<Size:32/signed, Rest/binary>>, St) when byte_size(Rest) >= Size ->
    <<Payload:Size/binary, Tail/binary>> = Rest,
    case handle_request(Payload, St) of
        {noreply, St1} -> parse(Tail, St1);
        {parked, St1} ->
            %% K-07: keep the unparsed tail; it is dispatched, in order, once
            %% the parked Fetch has been answered.
            {parked, St1#st{buffer = Tail}};
        Stop -> Stop
    end;
parse(Buffer, St) ->
    {noreply, St#st{buffer = Buffer}}.

handle_request(<<ApiKey:16/signed, ApiVersion:16/signed,
                 CorrelationId:32/signed, Rest/binary>> = _Payload, St) ->
    {Header, Body} = request_header(ApiKey, ApiVersion, Rest),
    ClientId = maps:get(client_id, Header, undefined),
    St1 = St#st{client_id = ClientId},
    dispatch(ApiKey, ApiVersion, CorrelationId, Body, St1);
handle_request(_Other, St) ->
    {stop, protocol_error, St}.

%% ApiVersions is sent before any version negotiation. Its request header is
%% the classic one and the body is version-specific, so nothing here is needed
%% to answer it (the reply only depends on the requested version). Skipping the
%% body keeps the adapter compatible with both header encodings.
request_header(?API_VERSIONS, _Version, _Bin) ->
    {#{client_id => undefined}, <<>>};
request_header(_ApiKey, _Version, Bin) ->
    {ClientId, R1} = kafka_codec:get_nullable_string(Bin),
    {#{client_id => ClientId}, R1}.

%%%_* Dispatch ------------------------------------------------------------

dispatch(?API_VERSIONS, Version, Corr, Body, St) ->
    handle_api_versions(Version, Corr, Body, St);
dispatch(?SASL_HANDSHAKE, 1, Corr, Body, St) ->
    handle_sasl_handshake(Corr, Body, St);
dispatch(?SASL_AUTHENTICATE, 1, Corr, Body, St) ->
    handle_sasl_authenticate(Corr, Body, St);
dispatch(_ApiKey, _Version, _Corr, _Body,
         #st{sasl_done = false} = St) ->
    case broker_security:auth_required(<<"kafka">>) of
        true -> {stop, normal, St};
        false -> dispatch_authenticated(_ApiKey, _Version, _Corr, _Body, St)
    end;
dispatch(ApiKey, Version, Corr, Body, St) ->
    dispatch_authenticated(ApiKey, Version, Corr, Body, St).

dispatch_authenticated(?METADATA, Version, Corr, Body, St)
  when Version =:= 7; Version =:= 8 ->
    handle_metadata(Version, Corr, Body, St);
dispatch_authenticated(?PRODUCE, Version, Corr, Body, St)
  when Version =:= 7; Version =:= 8 ->
    handle_produce(Version, Corr, Body, St);
dispatch_authenticated(?FETCH, 11, Corr, Body, St) ->
    handle_fetch(Corr, Body, St);
dispatch_authenticated(?LIST_OFFSETS, 5, Corr, Body, St) ->
    handle_list_offsets(Corr, Body, St);
dispatch_authenticated(?FIND_COORDINATOR, 2, Corr, Body, St) ->
    handle_find_coordinator(Corr, Body, St);
dispatch_authenticated(?JOIN_GROUP, 5, Corr, Body, St) ->
    handle_join_group(Corr, Body, St);
dispatch_authenticated(?CREATE_TOPICS, 0, Corr, Body, St) ->
    handle_create_topics(Corr, Body, St);
dispatch_authenticated(?DELETE_TOPICS, 0, Corr, Body, St) ->
    handle_delete_topics(Corr, Body, St);
dispatch_authenticated(?CREATE_PARTITIONS, 0, Corr, Body, St) ->
    handle_create_partitions(Corr, Body, St);
dispatch_authenticated(?DELETE_GROUPS, 0, Corr, Body, St) ->
    handle_delete_groups(Corr, Body, St);
dispatch_authenticated(?ALTER_CONFIGS, 0, Corr, Body, St) ->
    handle_alter_configs(Corr, Body, St);
dispatch_authenticated(?SYNC_GROUP, 3, Corr, Body, St) ->
    handle_sync_group(Corr, Body, St);
dispatch_authenticated(?HEARTBEAT, 3, Corr, Body, St) ->
    handle_heartbeat(Corr, Body, St);
dispatch_authenticated(?LEAVE_GROUP, Version, Corr, Body, St)
  when Version =:= 2; Version =:= 3 ->
    handle_leave_group(Version, Corr, Body, St);
dispatch_authenticated(?OFFSET_COMMIT, 7, Corr, Body, St) ->
    handle_offset_commit(Corr, Body, St);
dispatch_authenticated(?OFFSET_FETCH, 5, Corr, Body, St) ->
    handle_offset_fetch(Corr, Body, St);
dispatch_authenticated(?INIT_PRODUCER_ID, 0, Corr, Body, St) ->
    handle_init_producer_id(Corr, Body, St);
dispatch_authenticated(?DELETE_RECORDS, 2, Corr, Body, St) ->
    handle_delete_records(Corr, Body, St);
dispatch_authenticated(?LIST_GROUPS, 2, Corr, Body, St) ->
    handle_list_groups(Corr, Body, St);
dispatch_authenticated(?DESCRIBE_GROUPS, 4, Corr, Body, St) ->
    handle_describe_groups(Corr, Body, St);
dispatch_authenticated(?DESCRIBE_CONFIGS, 1, Corr, Body, St) ->
    handle_describe_configs(Corr, Body, St);
dispatch_authenticated(ApiKey, _Version, _Corr, _Body, St) ->
    {stop, {unsupported_api, ApiKey}, St}.

%%%_* SASL ----------------------------------------------------------------

%% @doc SaslHandshake (API 17, v1): the client names the mechanism.
%%
%% The reply lists the mechanisms this broker offers.  Only PLAIN is
%% implemented: it is the one the official kafka-clients speaks without a
%% Kerberos/JAAS realm, and it carries exactly the user/password pair the
%% shared identity table holds.
handle_sasl_handshake(Corr, Body, St) ->
    {Mechanism, _} = kafka_codec:get_string(Body),
    case Mechanism of
        <<"PLAIN">> ->
            %% error_code 0 = none; mechanisms = ["PLAIN"].
            Reply = iolist_to_binary(
                       [kafka_codec:int16(0),
                        kafka_codec:array(fun kafka_codec:string/1, [<<"PLAIN">>])]),
            send_response(Corr, Reply, St);
        _ ->
            %% error_code 33 = UNSUPPORTED_SASL_MECHANISM.
            Reply = iolist_to_binary(
                       [kafka_codec:int16(33),
                        kafka_codec:array(fun kafka_codec:string/1, [])]),
            send_response(Corr, Reply, St)
    end.

%% @doc SaslAuthenticate (API 36, v1): the client sends the credentials.
%%
%% PLAIN's payload is `\0username\0password'.  It resolves against the shared
%% broker_security identity table (S7) -- the same table MQTT uses -- so a
%% Kafka client authenticates into the same identity space as every other
%% protocol and gets the tenant from the same user record.
handle_sasl_authenticate(Corr, _Body, #st{sasl_done = true} = St) ->
    %% Identity is fixed for the connection lifetime. In particular, never
    %% replace tenant/principal while groups or pending_sync still belong to the
    %% old identity. Failed pre-authentication attempts remain retryable.
    send_response(Corr, sasl_authentication_failed(), St);
handle_sasl_authenticate(Corr, Body,
                         #st{sasl_done = false, groups = Groups,
                             pending_sync = Pending} = St)
  when map_size(Groups) =:= 0, map_size(Pending) =:= 0 ->
    {AuthBytes, _} = kafka_codec:get_bytes(Body),
    case authenticate(AuthBytes) of
        {ok, Identity} ->
            St1 = St#st{tenant = maps:get(tenant_id, Identity),
                        principal = maps:get(principal, Identity),
                        sasl_done = true},
            %% MQ-17 #10: index this live session so a revocation can evict it,
            %% then re-check to close the revoke-vs-register race window.
            ok = broker_revocation:register_session(St1#st.principal, self()),
            %% error_code 0, no error message, empty auth bytes,
            %% session lifetime 0 (the session does not expire).
            Reply = <<(kafka_codec:int16(0))/binary,
                      (kafka_codec:nullable_string(undefined))/binary,
                      (kafka_codec:bytes(<<>>))/binary,
                      (kafka_codec:int64(0))/binary>>,
            case broker_security:revoked(St1#st.principal) of
                true -> {stop, normal, St1};
                false -> send_response(Corr, Reply, St1)
            end;
        {error, _} ->
            send_response(Corr, sasl_authentication_failed(), St)
    end;
handle_sasl_authenticate(Corr, _Body, St) ->
    send_response(Corr, sasl_authentication_failed(), St).

sasl_authentication_failed() ->
    %% error_code 58 = SASL_AUTHENTICATION_FAILED.
    <<(kafka_codec:int16(58))/binary,
      (kafka_codec:nullable_string(<<"Authentication failed: Invalid username or password">>))/binary,
      (kafka_codec:bytes(<<>>))/binary,
      (kafka_codec:int64(0))/binary>>.

%% @doc Resolve a PLAIN payload against the shared identity table.
%%
%% PLAIN is `\0username\0password'.  An empty user AND password is what a
%% client with no credentials sends -- that is "no credential offered", not a
%% wrong one.
authenticate(AuthBytes) when is_binary(AuthBytes) ->
    case binary:split(AuthBytes, <<0>>, [global]) of
        [_, <<>>, <<>>] -> anonymous();
        [_, User, Pass] ->
            case broker_security:authenticate_conn({user_pass, User, Pass}) of
                {ok, Identity} -> {ok, Identity};
                {error, _} -> {error, unauthenticated}
            end;
        _ ->
            {error, unauthenticated}
    end;
authenticate(_Other) ->
    {error, unauthenticated}.

anonymous() ->
    case broker_security:auth_required(<<"kafka">>) of
        true -> {error, unauthenticated};
        false -> {ok, #{principal => undefined,
                        tenant_id => broker_security:default_tenant()}}
    end.

%%%_* ApiVersions ---------------------------------------------------------

handle_api_versions(Version, Corr, Body, St) ->
    %% S12-B (ADR-032 D7): ApiVersions is the first request a Kafka client sends
    %% and the moment the version is known, so it is the first point a refusal
    %% can be encoded as a response frame instead of a bare close. A client that
    %% is refused here has sent exactly one request and gets one answer.
    case admit(St) of
        {ok, St0} -> do_api_versions(Version, Corr, Body, St0);
        {error, St0} ->
            %% error_code 56 = KAFKA_STORAGE_ERROR is the nearest "this broker
            %% cannot serve you"; 51 (UNKNOWN_SERVER_ERROR) would be a lie about
            %% the cause. The text carries the real reason for an operator.
            Reply = <<(kafka_codec:int16(56))/binary,
                      (kafka_codec:nullable_string(
                         <<"broker is at connection capacity">>))/binary,
                      (kafka_codec:int32(0))/binary>>,
            {noreply, St1} = send_response(Corr, Reply, St0),
            {stop, normal, St1}
    end.

do_api_versions(Version, Corr, Body, St) ->
    %% ApiVersions is the one API a client sends before any version
    %% negotiation, so the reply must match the request's encoding: v0-v2 are
    %% non-flexible, v3+ are flexible. The request body (software name and
    %% version) is opaque here.
    _ = Body,
    Entries = lists:sort([{Key, Min, Max} || {Key, Min, Max} <- ?SUPPORTED] ++
                         [{?API_VERSIONS, 0, 3}]),
    BodyOut =
        case Version >= 3 of
            true ->
                Encoded =
                    [<<Key:16/signed, Min:16/signed, Max:16/signed,
                       (kafka_codec:tagged_fields(#{}))/binary>>
                     || {Key, Min, Max} <- Entries],
                iolist_to_binary(
                  [<<0:16/signed>>,
                   kafka_codec:compact_array(fun(B) -> B end, Encoded),
                   <<0:32/signed>>,
                   kafka_codec:tagged_fields(#{})]);
            false ->
                Encoded =
                    [<<Key:16/signed, Min:16/signed, Max:16/signed>>
                     || {Key, Min, Max} <- Entries],
                Base = [<<0:16/signed>>,
                        kafka_codec:array(fun(B) -> B end, Encoded)],
                Tail = case Version of
                           0 -> [];
                           _ -> <<0:32/signed>>
                       end,
                iolist_to_binary([Base, Tail])
        end,
    send_response(Corr, BodyOut, St).

%%%_* Metadata ------------------------------------------------------------

handle_metadata(Version, Corr, Body, St) ->
    {Topics, R1} = kafka_codec:get_nullable_array(fun kafka_codec:get_string/1, Body),
    {_AllowAuto, _R2} = kafka_codec:get_bool(R1),
    Names = case Topics of
                undefined -> [];
                List -> List
            end,
    TopicEntries = [metadata_topic(Version, Name, St) || Name <- Names],
    Brokers = [iolist_to_binary([<<?NODE_ID:32/signed>>,
                                 kafka_codec:string(?HOST),
                                 <<(St#st.port):32/signed>>,
                                 kafka_codec:nullable_string(undefined)])],
    %% v8 adds per-topic and cluster authorized operations; v7 does not carry
    %% them at all, and an extra field there makes the client misparse the tail.
    ClusterOps = case Version >= 8 of
                     true -> [<<-2147483648:32/signed>>];
                     false -> []
                 end,
    BodyOut = iolist_to_binary(
                [<<0:32/signed>>,                    % throttle
                 kafka_codec:array(fun(B) -> B end, Brokers),
                 kafka_codec:nullable_string(<<"unified-mq">>),
                 <<?NODE_ID:32/signed>>,
                 kafka_codec:array(fun(B) -> B end, TopicEntries)]
                ++ ClusterOps),
    send_response(Corr, BodyOut, St).

%% Metadata is a read-side channel too. Deny before looking at partitions or
%% touching storage, and omit all partition metadata for the denied topic.
metadata_topic(Version, Name, St) ->
    AuthorizedOps = case Version >= 8 of
                        true -> [<<-1:32/signed>>];
                        false -> []
                    end,
    case acl_consume_allowed(Name, St) of
        true ->
            Partitions = partition_count(),
            iolist_to_binary(
              [<<0:16/signed>>,
               kafka_codec:string(Name),
               <<0:8>>,
               kafka_codec:array(fun(P) -> partition_entry(P) end,
                                 lists:seq(0, Partitions - 1))]
              ++ AuthorizedOps);
        false ->
            deny_consume(Name, St),
            iolist_to_binary(
              [<<29:16/signed>>,                     % TOPIC_AUTHORIZATION_FAILED
               kafka_codec:string(Name),
               <<0:8>>,
               kafka_codec:array(fun(_P) -> <<>> end, [])]
              ++ AuthorizedOps)
    end.

partition_entry(P) ->
    iolist_to_binary(
      [<<0:16/signed>>,                              % error: NONE
       <<P:32/signed>>,
       <<?NODE_ID:32/signed>>,
       <<-1:32/signed>>,                             % leader epoch: unknown
       kafka_codec:array(fun(X) -> <<X:32/signed>> end, [?NODE_ID]),
       kafka_codec:array(fun(X) -> <<X:32/signed>> end, [?NODE_ID]),
       kafka_codec:array(fun(X) -> <<X:32/signed>> end, [])]).

%%%_* Produce -------------------------------------------------------------

handle_produce(Version, Corr, Body, St) ->
    {TransactionalId, R1} = kafka_codec:get_nullable_string(Body),
    {Acks, R2} = kafka_codec:get_int16(R1),
    {_Timeout, R3} = kafka_codec:get_int32(R2),
    {Topics, _R4} = kafka_codec:get_array(fun get_produce_topic/1, R3),
    {Responses, St1} =
        lists:foldl(
          fun({Name, Partitions}, {Acc, StAcc}) ->
                  {Parts, StNext} =
                      produce_parts(Version, TransactionalId, Name, Partitions,
                                    StAcc),
                  Body1 = iolist_to_binary(
                            [kafka_codec:string(Name),
                             kafka_codec:array(fun(X) -> X end, Parts)]),
                  {[Body1 | Acc], StNext}
          end, {[], St}, Topics),
    BodyOut = iolist_to_binary(
                [kafka_codec:array(fun(X) -> X end, lists:reverse(Responses)),
                 <<0:32/signed>>]),
    case Acks of
        0 -> {noreply, St1};
        _ -> send_response(Corr, BodyOut, St1)
    end.

%% Every partition of a topic, threading the connection state (the idempotent
%% producer table changes when records are appended).
produce_parts(Version, TransactionalId, _Name, Partitions, St)
  when TransactionalId =/= undefined ->
    %% Transactions are not implemented: refuse every partition with
    %% INVALID_TXN_STATE (48) instead of silently writing a non-transactional
    %% record.
    {[produce_error(Version, Index, 48) || {Index, _Records} <- Partitions], St};
produce_parts(Version, undefined, Name, Partitions, St) ->
    lists:mapfoldl(fun({Index, Records}, StAcc) ->
                           produce_partition(Version, Name, {Index, Records},
                                             StAcc)
                   end, St, Partitions).

get_produce_topic(Bin) ->
    {Name, R1} = kafka_codec:get_string(Bin),
    {Parts, R2} = kafka_codec:get_array(fun get_produce_partition/1, R1),
    {{Name, Parts}, R2}.

get_produce_partition(Bin) ->
    {Index, R1} = kafka_codec:get_int32(Bin),
    {Records, R2} = kafka_codec:get_nullable_bytes(R1),
    {{Index, Records}, R2}.

produce_partition(Version, Topic, {Index, Records}, St) ->
    case Index >= 0 andalso Index < partition_count() of
        false ->
            {produce_error(Version, Index, 3), St};     % UNKNOWN_TOPIC_OR_PARTITION
        true ->
            %% ACL gate on the topic a record would be written to. The
            %% destination is the same `kafka/<topic>' form routing and
            %% fetching use, so an ACL `pattern' matches what the client
            %% addressed; the tenant is the connection's own (set from its
            %% SASL identity, or the default tenant when anonymous). A denied
            %% produce is refused with the Kafka wire protocol's own
            %% authorization-failure code 29 (TOPIC_AUTHORIZATION_FAILED) per
            %% partition, exactly as a real broker answers it -- no append, so
            %% the topic's shared offset counter does not advance.
            case acl_produce_allowed(Topic, St) of
                false ->
                    broker_metrics:inc(authz_failures),
                    logger:warning("kafka produce not authorized topic=~p "
                                   "principal=~p", [Topic, St#st.principal]),
                    {produce_error(Version, Index, 29), St}; % TOPIC_AUTHORIZATION_FAILED
                true ->
                    case kafka_codec:decode_record_batches(Records) of
                        {ok, Batches, _Tail} ->
                            append_batches(Version, Topic, Index, Batches, St);
                        {error, {unsupported_compression, _}} ->
                            {produce_error(Version, Index, 76), St}; % UNSUPPORTED_COMPRESSION_TYPE
                        {error, _Reason} ->
                            {produce_error(Version, Index, 2), St} % CORRUPT_MESSAGE
                    end
            end
    end.

%% ACL decision for a produce to `Topic'. Same shape as the other protocols'
%% publish gate: authorize/2 with the connection principal and tenant, and the
%% `/`-normalised destination (here `kafka/<topic>', already the routing key).
%% An anonymous connection (principal `undefined') is out of the ACL under
%% `allow' and rule-list postures and refused only under `deny' -- identical to
%% NATS/CoAP, so the default `allow' posture does not break anonymous produce.
acl_produce_allowed(Topic, #st{principal = Principal, tenant = Tenant}) ->
    broker_security:authorize(
      Principal,
      #{action => publish, tenant_id => Tenant,
        destination => destination(Topic)}) =:= allow.

%% Same authorization and anonymous semantics as produce, but action=subscribe.
%% Every read-side entry point calls this before storage or group state access.
acl_consume_allowed(Topic, #st{principal = Principal, tenant = Tenant}) ->
    broker_security:authorize(
      Principal,
      #{action => subscribe, tenant_id => Tenant,
        destination => destination(Topic)}) =:= allow.

%% K-10: DeleteRecords changes a topic's low watermark for every reader of the
%% shared partition, so it is the admin action, not a read or a write.
acl_admin_allowed(Topic, #st{principal = Principal, tenant = Tenant}) ->
    broker_security:authorize(
      Principal,
      #{action => admin, tenant_id => Tenant,
        destination => destination(Topic)}) =:= allow.

deny_admin(Topic, St) ->
    broker_metrics:inc(authz_failures),
    logger:warning("kafka admin not authorized topic=~p principal=~p",
                   [Topic, St#st.principal]),
    ok.

%% K-11: a consumer group is addressed by its own name, not by a topic
%% destination, so group-scoped admin reads get their own check. Reusing the
%% topic rule (`kafka/<group>`) would let a `kafka/#` topic grant double as a
%% group grant, which is not what an operator wrote.
acl_group_admin_allowed(Group, #st{principal = Principal, tenant = Tenant}) ->
    broker_security:authorize(
      Principal,
      #{action => admin, tenant_id => Tenant, destination => Group}) =:= allow.

deny_group_admin(Group, St) ->
    broker_metrics:inc(authz_failures),
    logger:warning("kafka group admin not authorized group=~p principal=~p",
                   [Group, St#st.principal]),
    ok.

deny_consume(Topic, St) ->
    broker_metrics:inc(authz_failures),
    logger:warning("kafka consume not authorized topic=~p principal=~p",
                   [Topic, St#st.principal]),
    ok.

%% Kafka offsets are per topic-partition and start at 0. The broker partition
%% is shared by every topic, so the Kafka offset of a record is its index
%% among that topic's records in the partition; Produce returns that index as
%% `base_offset' and Fetch/ListOffsets translate back the same way.
append_batches(Version, Topic, Partition, Batches, St) ->
    Destination = destination(Topic),
    Refs = route_refs(Destination, St),
    case plan_idempotent(Topic, Partition, Batches, St#st.producers) of
        {error, Code} ->
            {produce_error(Version, Partition, Code), St};
        {ok, [], Duplicates} ->
            %% Every batch in the request is a retry of records already in the
            %% log: answer the offset those records already have, append
            %% nothing. This is what makes `acks=all' + retries idempotent
            %% instead of duplicating.
            {FirstOffset, _Range} = hd(Duplicates),
            {produce_ok(Version, Partition, FirstOffset), St};
        {ok, Append, _Duplicates} ->
            Records = lists:append([Rs || {#{records := Rs}, _First} <- Append]),
            do_append(Version, Topic, Partition, Destination, Refs, Records,
                      Append, St)
    end.

do_append(Version, Topic, Partition, Destination, Refs, Records, Append, St) ->
    case prepare_records(Topic, Partition, Records, Destination, St, []) of
        {error, _Reason} = Error ->
            {produce_failure(Version, Partition, Error), St};
        {ok, Accepted} ->
            case broker_queue:append_batch(Partition, Accepted, fsync) of
                {ok, []} ->
                    {produce_ok(Version, Partition,
                                topic_count(Partition, Destination)), St};
                {ok, [FirstPhysical | _] = Offsets} ->
                    %% Later appends may already be visible; only this batch's
                    %% predecessors contribute to its logical base offset.
                    Base = topic_count_before(Partition, Destination, FirstPhysical),
                    dispatch_records(lists:zip(Accepted, Offsets), Partition, Refs),
                    Producers = commit_producers(Topic, Partition, Append, Base,
                                                 St#st.producers),
                    {produce_ok(Version, Partition, Base),
                     St#st{producers = Producers}};
                {error, _Reason} = Error ->
                    {produce_failure(Version, Partition, Error), St}
            end
    end.

%%%_* Idempotent producer (K-05) ------------------------------------------

%% Keep this many batch ranges per producer: a retry can only ask about
%% something recent, and Kafka's own producer state is bounded the same way.
-define(PRODUCER_HISTORY, 5).

%% Split a produce request's batches into "append these" and "this range is
%% already in the log, answer with the original offset".
%%
%% Kafka's sequence contract, per `{ProducerId, Topic, Partition}' (the topic
%% is part of the key here because a broker partition holds every topic):
%%   * seq == last + 1  -> append;
%%   * seq =< last      -> a retry: if the whole range was appended before,
%%                         answer its base offset, otherwise the sequence is
%%                         too old to answer -> OUT_OF_ORDER_SEQUENCE_NUMBER;
%%   * seq > last + 1   -> OUT_OF_ORDER_SEQUENCE_NUMBER (45), nothing appended;
%%   * a lower producer epoch than the stored one is fenced with
%%     INVALID_PRODUCER_EPOCH (47); a higher epoch resets the sequence.
%% Batches without producer state (`producer_id' or `base_sequence' = -1) are
%% appended untouched: that client did not opt into idempotence.
%%
%% Validation covers the whole request before anything is written, so a
%% rejected request never leaves a prefix behind -- the same guarantee the
%% rest of the produce path gives.
plan_idempotent(Topic, Partition, Batches, Producers) ->
    plan_idempotent(Batches, {Topic, Partition}, Producers, [], []).

plan_idempotent([], _Key, _Producers, Append, Duplicates) ->
    {ok, lists:reverse(Append), lists:reverse(Duplicates)};
plan_idempotent([#{producer_id := Pid, producer_epoch := Epoch,
                   base_sequence := Seq, records := Records} = Batch | Rest],
                {Topic, Partition} = Key, Producers, Append, Duplicates) ->
    Count = length(Records),
    case Pid >= 0 andalso Seq >= 0 of
        false ->
            plan_idempotent(Rest, Key, Producers, [{Batch, Seq} | Append],
                            Duplicates);
        true ->
            Key1 = {Pid, Topic, Partition},
            Prev = maps:get(Key1, Producers, undefined),
            case idempotent_step(Prev, Epoch, Seq, Count) of
                {error, Code} ->
                    {error, Code};
                {duplicate, BaseOffset} ->
                    plan_idempotent(Rest, Key, Producers,
                                    Append, [{BaseOffset, {Seq, Seq + Count - 1}}
                                             | Duplicates]);
                append ->
                    Producers1 = remember_range(Key1, Prev, Epoch, Seq, Count,
                                                Producers),
                    plan_idempotent(Rest, Key, Producers1,
                                    [{Batch, Seq} | Append], Duplicates)
            end
    end.

idempotent_step(undefined, _Epoch, 0, _Count) ->
    append;
idempotent_step(undefined, _Epoch, _Seq, _Count) ->
    %% A fresh producer id must start at sequence 0.
    {error, 45};                                    % OUT_OF_ORDER_SEQUENCE_NUMBER
idempotent_step(#{epoch := Stored}, Epoch, _Seq, _Count) when Epoch < Stored ->
    {error, 47};                                    % INVALID_PRODUCER_EPOCH
idempotent_step(#{epoch := Stored}, Epoch, Seq, _Count) when Epoch > Stored ->
    case Seq of
        0 -> append;                                 % new epoch: sequence restarts
        _ -> {error, 45}
    end;
idempotent_step(#{batches := Batches}, _Epoch, Seq, Count) ->
    Last = case Batches of
               [{_First, LastSeq, _Base} | _] -> LastSeq;
               [] -> -1
           end,
    case Seq of
        _ when Seq =:= Last + 1 ->
            append;
        _ when Seq =< Last ->
            case find_range(Batches, Seq, Seq + Count - 1) of
                {ok, -1} -> {error, 45};   % planned but not yet appended
                {ok, BaseOffset} -> {duplicate, BaseOffset};
                error -> {error, 45}
            end;
        _ ->
            {error, 45}
    end.

find_range([], _First, _Last) ->
    error;
find_range([{RangeFirst, RangeLast, BaseOffset} | _Rest], First, Last)
  when RangeFirst =< First, RangeLast >= Last ->
    {ok, BaseOffset};
find_range([_ | Rest], First, Last) ->
    find_range(Rest, First, Last).

%% Provisional state for the batches planned so far in this request. The base
%% offset of a batch is only known after the append, so it is filled in by
%% commit_producers/5 (-1 meanwhile; a retry of a batch from the same request
%% is refused rather than answered with a bogus offset).
remember_range(Key, Prev, Epoch, First, Count, Producers) ->
    Entries = case Prev of
                  #{epoch := Epoch, batches := Bs} -> Bs;
                  _ -> []                                   % new epoch
              end,
    Producers#{Key => #{epoch => Epoch,
                        batches => lists:sublist([{First, First + Count - 1, -1}
                                                  | Entries], ?PRODUCER_HISTORY)}}.

%% Once the append returned the base offset, record where each planned batch
%% actually landed so a later retry can be answered. `Offset' walks forward by
%% each batch's record count, matching the single append_batch/3 call.
commit_producers(Topic, Partition, Append, Base, Producers) ->
    {Producers1, _Next} =
        lists:foldl(
          fun({#{producer_id := Pid, base_sequence := Seq,
                 producer_epoch := Epoch, records := Records}, First},
              {Ps, Offset}) ->
                  Key = {Pid, Topic, Partition},
                  Count = length(Records),
                  Ps1 = case Pid >= 0 andalso Seq >= 0 of
                            false ->
                                %% A batch without producer state is not part
                                %% of the dedup contract: no entry, but it
                                %% still consumes offsets.
                                Ps;
                            true ->
                                %% The planned entry from remember_range/6
                                %% still carries the placeholder -1: drop it,
                                %% only appended ranges are answerable (a retry
                                %% of a planned-but-unappended batch must be
                                %% refused, never answered with a bogus offset).
                                Entries0 =
                                    case maps:get(Key, Ps, undefined) of
                                        #{epoch := Epoch, batches := Bs} -> Bs;
                                        _ -> []
                                    end,
                                Entries = [E || {_, _, Off} = E <- Entries0,
                                                Off =/= -1],
                                Ps#{Key =>
                                        #{epoch => Epoch,
                                          batches =>
                                              lists:sublist(
                                                [{First, First + Count - 1,
                                                  Offset} | Entries],
                                                ?PRODUCER_HISTORY)}}
                        end,
                  {Ps1, Offset + Count}
          end, {Producers, Base}, Append),
    Producers1.

prepare_records(_Topic, _Partition, [], _Destination, _St, Acc) ->
    {ok, lists:reverse(Acc)};
prepare_records(Topic, Partition, [Record | Rest], Destination, St, Acc) ->
    Msg = #broker_message{message_id = message_id(),
                          tenant_id = St#st.tenant,
                          destination = Destination,
                          partition_id = Partition,
                          payload = value_of(Record),
                          payload_encoding = raw,
                          headers = headers_of(Record),
                          proto_meta = #{<<"kafka">> =>
                                             #{<<"topic">> => Topic,
                                               <<"partition">> => Partition,
                                               <<"key">> => maps:get(key, Record, undefined),
                                               <<"timestamp">> => maps:get(timestamp, Record, 0)}},
                          persistence = durable,
                          reliability = fsync,
                          created_at = maps:get(timestamp, Record,
                                                erlang:system_time(millisecond)),
                          expires_at = undefined,
                          event = undefined},
    case broker_event:apply_policy(Msg) of
        {ok, Accepted} ->
            prepare_records(Topic, Partition, Rest, Destination, St,
                            [Accepted | Acc]);
        {error, Reason} ->
            {error, {cloudevent_rejected, Reason}}
    end.

dispatch_records([], _Partition, _Refs) ->
    ok;
dispatch_records([{Msg, Offset} | Rest], Partition, Refs) ->
    _ = try broker_subscription:dispatch(Refs, {Partition, Offset, Msg})
        catch _:_ -> ok
        end,
    dispatch_records(Rest, Partition, Refs).

%% Produce response partition entry. v8 adds the per-record error list and the
%% error message; v7 ends at log_start_offset. Emitting the v8 tail for a v7
%% request leaves the client with bytes it reads as the next partition.
produce_ok(Version, Partition, BaseOffset) ->
    iolist_to_binary(
      [<<Partition:32/signed, 0:16/signed>>,
       <<BaseOffset:64/signed>>,
       <<-1:64/signed>>,                        % log_append_time
       <<0:64/signed>>]                         % log_start_offset
      ++ produce_error_tail(Version)).

produce_failure(Version, Partition, {error, {cloudevent_rejected, _}}) ->
    produce_error(Version, Partition, 87);             % INVALID_RECORD
produce_failure(Version, Partition, {error, _Reason}) ->
    produce_error(Version, Partition, 2).              % CORRUPT_MESSAGE

value_of(Record) ->
    case maps:get(value, Record, undefined) of
        undefined -> <<>>;
        Value -> Value
    end.

headers_of(Record) ->
    maps:from_list([{K, V} || {K, V} <- maps:get(headers, Record, []),
                              K =/= undefined, V =/= undefined]).

produce_error(Version, Partition, Code) ->
    iolist_to_binary(
      [<<Partition:32/signed, Code:16/signed>>,
       <<-1:64/signed>>,
       <<-1:64/signed>>,
       <<-1:64/signed>>]
      ++ produce_error_tail(Version)).

produce_error_tail(Version) when Version >= 8 ->
    [kafka_codec:array(fun(X) -> X end, []),     % record_errors
     kafka_codec:nullable_string(undefined)];    % error_message
produce_error_tail(_Version) ->
    [].

%%%_* Fetch ---------------------------------------------------------------

handle_fetch(Corr, Body, St) ->
    handle_fetch(Corr, Body, St, false).

%% K-07 delayed operation (`max_wait' / `min_bytes'). `Deadline' is the
%% monotonic millisecond by which the reply must be sent even if `min_bytes'
%% was never reached: it is minted on the first attempt and reused by every
%% wake-up, so a spurious wake does not restart the wait. `Force' answers now.
%% While parked, the connection stops reading the socket (see `on_data/2'),
%% so responses stay in request order -- the same FIFO the Java client's
%% `inFlightRequests' requires. The price is that a pipelined request behind a
%% parked Fetch waits up to `max_wait'; clients that pipeline (producers) do
%% not send Fetch, and a consumer fetches one partition set at a time.
%% First arrival of a request: parse it, resolve its fetch session (K-15) and
%% answer now or park. A parked re-evaluation never comes back here -- `wake_fetch'
%% resumes the stored plan through `continue_fetch/5' directly, so the session
%% epoch is not replayed.
handle_fetch(Corr, Body, St, Force0) ->
    Req = parse_fetch(Body),
    {Resolution, St1} = resolve_fetch_session(Req, St),
    continue_fetch(Corr, #{req => Req, resolution => Resolution},
                   St1, undefined, Force0).

%% Answer the request now, or park it waiting for `min_bytes'. `Resolution'
%% is a map with `session_id' (what the response reports), `error' (top-level
%% session error, 0 for success) and `topics' (the effective partition set:
%% the request's own set for a sessionless/initial request, the whole session
%% for an incremental one).
continue_fetch(Corr, #{req := Req, resolution := Resolution}, St, Deadline0,
               Force0) ->
    #{max_wait := MaxWait, min_bytes := MinBytes, max_bytes := MaxBytes,
      isolation := Isolation} = Req,
    #{session_id := SessionIdOut, error := TopError} = Resolution,
    case TopError of
        0 ->
            #{topics := Topics} = Resolution,
            Evaluated =
                [begin
                     {Name, Parts} = Topic,
                     PartitionResults =
                         [fetch_partition(Name, P, MaxBytes, Isolation, St)
                          || P <- Parts],
                     Encoded = [Bin || {Bin, _Info} <- PartitionResults],
                     {iolist_to_binary(
                        [kafka_codec:string(Name),
                         kafka_codec:array(fun(X) -> X end, Encoded)]),
                      [Info || {_Bin, Info} <- PartitionResults]}
                 end || Topic <- Topics],
            Infos = lists:append([I || {_Bin, I} <- Evaluated]),
            Bytes = lists:sum([maps:get(bytes, I) || I <- Infos]),
            HasError = lists:any(fun(#{error := Code}) -> Code =/= 0 end, Infos),
            Now = erlang:monotonic_time(millisecond),
            Wait = max(0, min(MaxWait, ?FETCH_MAX_WAIT_MS)),
            Deadline = case Deadline0 of
                           undefined -> Now + Wait;
                           _ -> Deadline0
                       end,
            %% `min_bytes = 0' means "do not wait", exactly as Kafka reads it.
            %% An error (unknown partition, OFFSET_OUT_OF_RANGE, ACL denial) is
            %% a definitive answer and must not park either.
            Ready = Force0 orelse Now >= Deadline orelse HasError
                    orelse MinBytes =< 0 orelse Bytes >= MinBytes,
            case Ready of
                true ->
                    send_fetch_response(
                      Corr, SessionIdOut, 0, [B || {B, _} <- Evaluated], St);
                false ->
                    park_fetch(Corr, #{req => Req, resolution => Resolution},
                               Deadline, Topics, St)
            end;
        _ ->
            %% A session error answers at once with no partition data; the
            %% client resets its session and retries with a full request.
            send_fetch_response(Corr, SessionIdOut, TopError, [], St)
    end.

send_fetch_response(Corr, SessionIdOut, Error, EncodedTopics, St) ->
    BodyOut = iolist_to_binary(
                [<<0:32/signed>>,                  % throttle
                 <<Error:16/signed>>,              % error: top level
                 <<SessionIdOut:32/signed>>,       % K-15 session id
                 kafka_codec:array(fun(X) -> X end, EncodedTopics)]),
    send_response(Corr, BodyOut, St).

%%%_* K-15 incremental fetch sessions --------------------------------------

%% Parse the v11 Fetch body. Sessions were added in v7; we advertise v11 only,
%% so every client sends the four session fields.
parse_fetch(Body) ->
    {_ReplicaId, R1} = kafka_codec:get_int32(Body),
    {MaxWait, R2} = kafka_codec:get_int32(R1),
    {MinBytes, R3} = kafka_codec:get_int32(R2),
    {MaxBytes, R4} = kafka_codec:get_int32(R3),
    {Isolation, R5} = kafka_codec:get_int8(R4),
    {SessionId, R6} = kafka_codec:get_int32(R5),
    {SessionEpoch, R7} = kafka_codec:get_int32(R6),
    {Topics, R8} = kafka_codec:get_array(fun get_fetch_topic/1, R7),
    {Forgotten, R9} = kafka_codec:get_array(fun get_forgotten/1, R8),
    {_Rack, _R10} = kafka_codec:get_string(R9),
    #{max_wait => MaxWait, min_bytes => MinBytes, max_bytes => MaxBytes,
      isolation => Isolation, session_id => SessionId,
      session_epoch => SessionEpoch, topics => Topics, forgotten => Forgotten}.

%% Resolve one request against the connection's session (KIP-227):
%%   * `session_epoch = -1' (FINAL_EPOCH): sessionless, or an explicit close
%%     when `session_id' is non-zero. Use the request's own partitions and
%%     drop whatever session this connection had.
%%   * `session_epoch = 0' (INITIAL_EPOCH) with `session_id = 0': start a new
%%     session; its partitions are the request's list. A non-zero id here is a
%%     protocol error, since a new session cannot also name an old one.
%%   * a positive epoch: incremental. It must name the live session and be
%%     exactly one past the last epoch the client used; `topics' add/update
%%     partitions and `forgotten' remove them. The effective set is the whole
%%     session, which is what makes the response correct even when the request
%%     lists nothing.
resolve_fetch_session(#{session_epoch := ?FETCH_FINAL_EPOCH,
                        session_id := SessionId,
                        topics := Topics},
                      St) ->
    _ = SessionId,
    {#{session_id => 0, error => 0, topics => normalize_topics(Topics)},
     St#st{fetch_session = undefined}};
resolve_fetch_session(#{session_epoch := ?FETCH_INITIAL_EPOCH,
                        session_id := 0,
                        topics := Topics,
                        forgotten := Forgotten},
                      St) ->
    case Forgotten of
        [] -> new_fetch_session(Topics, St);
        _ -> {session_error(?INVALID_FETCH_SESSION_EPOCH, 0), St}
    end;
resolve_fetch_session(#{session_epoch := ?FETCH_INITIAL_EPOCH,
                        session_id := SessionId},
                      St) ->
    {session_error(?INVALID_FETCH_SESSION_EPOCH, SessionId), St};
resolve_fetch_session(#{session_epoch := Epoch, session_id := SessionId,
                        topics := Topics, forgotten := Forgotten},
                      #st{fetch_session = Session} = St)
  when Epoch > 0, is_map(Session) ->
    LastEpoch = maps:get(epoch, Session),
    case {maps:get(id, Session), Epoch} of
        {SessionId, Expected} when Expected =:= LastEpoch + 1 ->
            incremental_fetch_session(Session, Epoch, Topics, Forgotten, St);
        {SessionId, _Stale} ->
            {session_error(?INVALID_FETCH_SESSION_EPOCH, SessionId), St};
        {_Other, _} ->
            {session_error(?FETCH_SESSION_ID_NOT_FOUND, SessionId), St}
    end;
resolve_fetch_session(#{session_epoch := Epoch, session_id := SessionId},
                      St) when Epoch > 0 ->
    {session_error(?FETCH_SESSION_ID_NOT_FOUND, SessionId), St};
resolve_fetch_session(#{session_id := SessionId}, St) ->
    {session_error(?INVALID_FETCH_SESSION_EPOCH, SessionId), St}.

new_fetch_session(Topics, St) ->
    Partitions = topics_to_map(Topics),
    case maps:size(Partitions) =< fetch_session_limit() of
        false ->
            %% No slot for this many partitions: answer sessionless and let the
            %% client fall back to full requests, as Kafka does when its
            %% session cache is full. Never a wrong number, just no session.
            {#{session_id => 0, error => 0, topics => normalize_topics(Topics)},
             St#st{fetch_session = undefined}};
        true ->
            SessionId = new_fetch_session_id(),
            Session = #{id => SessionId, epoch => ?FETCH_INITIAL_EPOCH,
                        partitions => Partitions},
            {#{session_id => SessionId, error => 0,
               topics => map_to_topics(Partitions)},
             St#st{fetch_session = Session}}
    end.

incremental_fetch_session(Session, Epoch, Topics, Forgotten, St) ->
    Partitions0 = maps:get(partitions, Session),
    Partitions1 = lists:foldl(
                    fun({Topic, Parts}, Acc) ->
                            lists:foldl(
                              fun(Partition, Acc1) ->
                                      maps:remove({Topic, Partition}, Acc1)
                              end, Acc, Parts)
                    end, Partitions0, Forgotten),
    Partitions2 = lists:foldl(
                    fun({Topic, Parts}, Acc) ->
                            lists:foldl(
                              fun({Partition, Offset, MaxBytes}, Acc1) ->
                                      maps:put({Topic, Partition},
                                               {Offset, MaxBytes}, Acc1)
                              end, Acc, Parts)
                    end, Partitions1, Topics),
    case maps:size(Partitions2) =< fetch_session_limit() of
        false ->
            {#{session_id => 0, error => 0, topics => normalize_topics(Topics)},
             St#st{fetch_session = undefined}};
        true ->
            Session1 = Session#{epoch => Epoch, partitions => Partitions2},
            {#{session_id => maps:get(id, Session),
               error => 0, topics => map_to_topics(Partitions2)},
             St#st{fetch_session = Session1}}
    end.

session_error(Code, SessionId) ->
    #{session_id => SessionId, error => Code, topics => []}.

fetch_session_limit() ->
    application:get_env(broker_proto_kafka, max_fetch_session_partitions,
                        ?DEFAULT_MAX_FETCH_SESSION_PARTITIONS).

%% A per-connection id only has to be unique among this connection's own
%% sessions, but it must fit a signed int32 and must not be Kafka's
%% `INVALID_SESSION_ID' (0).
new_fetch_session_id() ->
    (erlang:unique_integer([positive, monotonic]) rem 16#7FFFFFFF) + 1.

normalize_topics(Topics) ->
    map_to_topics(topics_to_map(Topics)).

topics_to_map(Topics) ->
    lists:foldl(
      fun({Topic, Parts}, Acc) ->
              lists:foldl(
                fun({Partition, Offset, MaxBytes}, Acc1) ->
                        maps:put({Topic, Partition}, {Offset, MaxBytes}, Acc1)
                end, Acc, Parts)
      end, #{}, Topics).

map_to_topics(Partitions) ->
    Sorted = lists:sort(maps:to_list(Partitions)),
    Grouped = lists:foldl(
                fun({{Topic, Partition}, {Offset, MaxBytes}}, Acc) ->
                        case lists:keyfind(Topic, 1, Acc) of
                            false ->
                                [{Topic, [{Partition, Offset, MaxBytes}]} | Acc];
                            {Topic, Ps} ->
                                lists:keyreplace(
                                  Topic, 1, Acc,
                                  {Topic, [{Partition, Offset, MaxBytes} | Ps]})
                        end
                end, [], Sorted),
    [{Topic, lists:sort(Ps)} || {Topic, Ps} <- lists:reverse(Grouped)].

%% A parked Fetch: remember the request and its resolved session (the epoch is
%% not replayed on wake), arm the deadline, and make sure this connection is
%% subscribed to every destination it is waiting on so a publish wakes it up
%% before `max_wait' expires.
park_fetch(Corr, Plan, Deadline, Topics, St) ->
    {ClientId, Watch} = ensure_fetch_watch(Topics, St),
    Now = erlang:monotonic_time(millisecond),
    Timer = erlang:send_after(max(0, Deadline - Now), self(),
                              {fetch_timeout, ClientId}),
    {parked,
     St#st{fetch_watch = Watch,
           pending_fetch = #{corr => Corr, plan => Plan, client_id => ClientId,
                             deadline => Deadline, timer => Timer}}}.

%% One wake-up subscription per connection, created on the first parked Fetch
%% and kept until the connection ends: `broker_subscription:dispatch/2' sends
%% `{broker_deliver, ClientId, ...}' to this process for a matching record.
%% One filter per destination is added the first time that destination is
%% fetched, so a consumer does not churn subscription entities on every idle
%% poll.
ensure_fetch_watch(Topics, #st{fetch_watch = Watch0, tenant = Tenant} = St) ->
    Destinations = lists:usort([destination(Name) || {Name, _Parts} <- Topics]),
    {ClientId, Filters} =
        case Watch0 of
            undefined ->
                Id = <<"kafka-fetch-",
                       (integer_to_binary(
                          erlang:unique_integer([positive, monotonic])))/binary>>,
                _ = try broker_subscription:attach(Id, self(), false)
                    catch _:_ -> ok
                    end,
                {Id, []};
            #{client_id := Id0, filters := Fs} ->
                {Id0, Fs}
        end,
    New = [D || D <- Destinations, not lists:member(D, Filters)],
    lists:foreach(
      fun(D) ->
              _ = try broker_subscription:subscribe(ClientId, D, 0, Tenant)
                  catch _:_ -> ok
                  end
      end, New),
    _ = St,
    {ClientId, #{client_id => ClientId, filters => Filters ++ New}}.

%% A record arrived or the deadline expired: answer the parked request (which
%% may immediately park again with the same deadline) and then resume any
%% request that was waiting behind it in the socket buffer.
wake_fetch(#st{pending_fetch = Pending} = St) ->
    #{corr := Corr, plan := Plan, deadline := Deadline, timer := Timer} = Pending,
    _ = erlang:cancel_timer(Timer),
    St1 = St#st{pending_fetch = undefined},
    case continue_fetch(Corr, Plan, St1, Deadline, false) of
        {parked, St2} -> {noreply, St2};
        {noreply, St2} -> resume_input(St2)
    end.

resume_input(St) ->
    case parse(St#st.buffer, St#st{buffer = <<>>}) of
        {noreply, St1} -> rearm(St1);
        {parked, St1} -> {noreply, St1};
        Stop -> Stop
    end.

%% Drop the wake-up subscription and any armed deadline. Idempotent, and used
%% by both a normal stop and `terminate/2'.
release_fetch(#st{pending_fetch = Pending, fetch_watch = Watch}) ->
    case Pending of
        #{timer := Timer} -> _ = erlang:cancel_timer(Timer), ok;
        _ -> ok
    end,
    case Watch of
        undefined ->
            ok;
        #{client_id := ClientId, filters := Filters} ->
            lists:foreach(
              fun(Filter) ->
                      _ = try broker_subscription:unsubscribe(ClientId, Filter)
                          catch _:_ -> ok
                          end
              end, Filters),
            _ = try broker_subscription:detach(ClientId, self())
                catch _:_ -> ok
                end,
            ok
    end.

get_fetch_topic(Bin) ->
    {Name, R1} = kafka_codec:get_string(Bin),
    {Parts, R2} = kafka_codec:get_array(fun get_fetch_partition/1, R1),
    {{Name, Parts}, R2}.

get_fetch_partition(Bin) ->
    {Partition, R1} = kafka_codec:get_int32(Bin),
    {_CurrentEpoch, R2} = kafka_codec:get_int32(R1),
    {FetchOffset, R3} = kafka_codec:get_int64(R2),
    {_LogStart, R4} = kafka_codec:get_int64(R3),
    {MaxBytes, R5} = kafka_codec:get_int32(R4),
    {{Partition, FetchOffset, MaxBytes}, R5}.

get_forgotten(Bin) ->
    {Name, R1} = kafka_codec:get_string(Bin),
    {Parts, R2} = kafka_codec:get_array(fun kafka_codec:get_int32/1, R1),
    {{Name, Parts}, R2}.

%% One partition of a Fetch response. Returns `{Encoded, Info}' where `Info'
%% carries the facts `handle_fetch/5' needs to decide whether the request can
%% be answered now: `bytes' (the record payload budget `take_entries/4' uses)
%% and `error' (0 or a Kafka error code; an error answers immediately).
fetch_partition(Topic, {Partition, FetchOffset, MaxBytes}, RequestMax, Isolation,
                St) ->
    case acl_consume_allowed(Topic, St) of
        false ->
            deny_consume(Topic, St),
            fetch_error(Partition, 29, -1);
        true ->
            case Partition >= 0 andalso Partition < partition_count() of
                false ->
                    fetch_error(Partition, 3, -1);
                true ->
                    %% K-10 D5: the lowest offset a consumer may ask for. A Fetch
                    %% below it gets OFFSET_OUT_OF_RANGE (1) -- the client resets
                    %% on it -- and every successful answer reports it as
                    %% `log_start_offset' so the client can prune what is gone.
                    LogStart = logical_start(Partition, destination(Topic)),
                    Limit = max(1, min(MaxBytes, RequestMax div max(1, 8))),
                    case fetch_window(Partition, destination(Topic), St#st.tenant,
                                      FetchOffset, Limit) of
                        {ok, _Total, _} when FetchOffset < 0;
                                             FetchOffset < LogStart ->
                            %% The client asked for an offset outside the log.
                            %% Kafka answers OFFSET_OUT_OF_RANGE so the consumer
                            %% can reset per auto.offset.reset; returning an
                            %% empty batch with error 0 would spin forever.
                            fetch_error(Partition, 1, LogStart);
                        {ok, Total, Selected} ->
                            Records = [record_entry(K, Msg) || {K, Msg} <- Selected],
                            Base = case Selected of
                                       [{K0, _} | _] -> K0;
                                       [] -> FetchOffset
                                   end,
                            Batch = kafka_codec:encode_record_batch(Base, Records),
                            Bytes = lists:sum([byte_size(value_of_msg(Msg)) + 64
                                               || {_K, Msg} <- Selected]),
                            {iolist_to_binary(
                               [<<Partition:32/signed, 0:16/signed>>,
                                <<Total:64/signed>>,          % shared high watermark B
                                <<(last_stable_offset(Total, Isolation)):64/signed>>,
                                <<LogStart:64/signed>>,       % log start offset
                                kafka_codec:nullable_array(
                                  fun(X) -> X end,
                                  aborted_transactions(Isolation)),
                                <<-1:32/signed>>,             % preferred read replica
                                kafka_codec:nullable_bytes(Batch)]),
                             #{bytes => Bytes, error => 0}};
                        {error, _} ->
                            fetch_error(Partition, 1, LogStart)
                    end
            end
    end.

%% K-08: the logical-offset index answers from a counter plus sparse anchors.
%% When it is disabled, or the process is down (it restarts empty), fall back to
%% the old full scan -- the answers are identical, only the cost changes.
fetch_window(Partition, Destination, Tenant, FetchOffset, Limit) ->
    index_call(fun() ->
                       kafka_topic_index:fetch(Partition, Destination, Tenant,
                                               FetchOffset, Limit)
               end,
               fun() ->
                       fetch_window_scan(Partition, Destination, Tenant,
                                         FetchOffset, Limit)
               end).

fetch_window_scan(Partition, Destination, Tenant, FetchOffset, Limit) ->
    case topic_entries(Partition, Destination, Tenant) of
        {ok, Entries, Total} ->
            Candidates = [E || {K, _Abs, _Msg} = E <- Entries, K >= FetchOffset],
            Selected = take_entries(Candidates, Limit, [], 0),
            {ok, Total, [{K, Msg} || {K, _Abs, Msg} <- Selected]};
        {error, _} = Error ->
            Error
    end.

topic_index_enabled() ->
    application:get_env(broker_proto_kafka, topic_index, true).

%% Assign destination-wide logical B while scanning physical Abs. A foreign
%% tenant's destination match consumes B but never enters the returned entries.
topic_entries(Partition, Destination) ->
    topic_entries(Partition, Destination, undefined).
topic_entries(Partition, Destination, Tenant) ->
    case broker_queue:watermarks(Partition) of
        {ok, _Committed, High} ->
            collect_entries(Partition, 0, High, Destination, Tenant, infinity, 0, []);
        {error, Reason} ->
            {error, Reason}
    end.

topic_entries_before(Partition, Destination, Before) ->
    case broker_queue:watermarks(Partition) of
        {ok, _Committed, High} ->
            collect_entries(Partition, 0, min(High, Before), Destination, undefined,
                            Before, 0, []);
        {error, Reason} ->
            {error, Reason}
    end.

collect_entries(_Partition, From, High, _Destination, _Tenant, _Before, K, Acc) when From >= High ->
    {ok, lists:reverse(Acc), K};
collect_entries(Partition, From, High, Destination, Tenant, Before, K, Acc) ->
    try broker_queue:read_from(Partition, From, 256) of
        {ok, [], _Next} ->
            {ok, lists:reverse(Acc), K};
        {ok, Page, Next} ->
            {K1, Acc1} = collect_page(Page, Destination, Tenant, Before, K, Acc),
            Next1 = case Next > From of
                        true -> Next;
                        false -> From + length(Page)
                    end,
            collect_entries(Partition, Next1, High, Destination, Tenant, Before,
                            K1, Acc1);
        {error, Reason} ->
            {error, Reason}
    catch
        Class:Reason -> {error, {read_crashed, {Class, Reason}}}
    end.

collect_page([], _Destination, _Tenant, _Before, K, Acc) ->
    {K, Acc};
collect_page([{Abs, _Msg} | _Rest], _Destination, _Tenant, Before, K, Acc)
  when Abs >= Before ->
    {K, Acc};
collect_page([{_Abs, Msg} | Rest], Destination, Tenant, Before, K, Acc) ->
    case Msg#broker_message.destination =:= Destination of
        true ->
            K1 = K + 1,
            case Tenant =:= undefined orelse Msg#broker_message.tenant_id =:= Tenant of
                true -> collect_page(Rest, Destination, Tenant, Before, K1,
                                     [{K, _Abs, Msg} | Acc]);
                false -> collect_page(Rest, Destination, Tenant, Before, K1, Acc)
            end;
        false ->
            collect_page(Rest, Destination, Tenant, Before, K, Acc)
    end.

topic_count(Partition, Destination) ->
    case topic_index_count(Partition, Destination) of
        {ok, Total} -> Total;
        {error, _} -> 0
    end.

topic_count_before(Partition, Destination, Before) ->
    case topic_index_count_before(Partition, Destination, Before) of
        {ok, Total} -> Total;
        {error, _} -> 0
    end.

topic_index_count(Partition, Destination) ->
    index_call(fun() -> kafka_topic_index:count(Partition, Destination) end,
               fun() -> topic_count_scan(Partition, Destination) end).

topic_index_count_before(Partition, Destination, Before) ->
    index_call(fun() ->
                       kafka_topic_index:count_before(Partition, Destination,
                                                      Before)
               end,
               fun() ->
                       topic_count_before_scan(Partition, Destination, Before)
               end).

%% K-10 D5: the effective logical start, `max(retention base count, floor)`. No
%% log scan: the index records both numbers, and `DeleteRecords' is what raises
%% the floor. With the index off (or down) the same boundary is the count of this
%% destination's records below the physical log start -- the old way, same value.
logical_start(Partition, Destination) ->
    case topic_index_enabled() of
        true ->
            try kafka_topic_index:logical_start(Partition, Destination) of
                {ok, Start} -> Start;
                {error, _} -> logical_start_scan(Partition, Destination)
            catch
                exit:_ -> logical_start_scan(Partition, Destination)
            end;
        false ->
            logical_start_scan(Partition, Destination)
    end.

logical_start_scan(Partition, Destination) ->
    case broker_queue:log_start(Partition) of
        {ok, Physical} ->
            case topic_count_before_scan(Partition, Destination, Physical) of
                {ok, Count} -> Count;
                {error, _} -> 0
            end;
        {error, _} ->
            0
    end.

%% Call the index, falling back to the scan when it is disabled, still warming a
%% cold log (it answers `{warming, P}' rather than blocking), or down (a
%% gen_server call to a missing process exits; a restart re-creates empty
%% tables, which is the same "not there yet" case). Answers are identical, only
%% the cost changes.
index_call(Fun, Fallback) ->
    case topic_index_enabled() of
        true ->
            try Fun() of
                {warming, _} -> Fallback();
                Result -> Result
            catch
                exit:_ -> Fallback()
            end;
        false ->
            Fallback()
    end.

topic_count_scan(Partition, Destination) ->
    case topic_entries(Partition, Destination) of
        {ok, _Entries, Total} -> {ok, Total};
        {error, _} = Error -> Error
    end.

topic_count_before_scan(Partition, Destination, Before) ->
    case topic_entries_before(Partition, Destination, Before) of
        {ok, _Entries, Total} -> {ok, Total};
        {error, _} = Error -> Error
    end.

%% At most `Limit' bytes, but always at least one record so a consumer that
%% asks for a tiny partition budget still makes progress.
take_entries([], _Limit, Acc, _Bytes) ->
    lists:reverse(Acc);
take_entries([{_, _, Msg} = Entry | Rest], Limit, Acc, Bytes) ->
    Size = byte_size(value_of_msg(Msg)) + 64,
    case Acc =/= [] andalso Bytes + Size > Limit of
        true -> lists:reverse(Acc);
        false -> take_entries(Rest, Limit, [Entry | Acc], Bytes + Size)
    end.

value_of_msg(Msg) ->
    Msg#broker_message.payload.

record_entry(Offset, Msg) ->
    #{offset => Offset,
      timestamp => Msg#broker_message.created_at,
      key => kafka_key(Msg),
      value => value_of_msg(Msg),
      headers => kafka_headers(Msg)}.

kafka_key(Msg) ->
    case Msg#broker_message.proto_meta of
        #{<<"kafka">> := #{<<"key">> := Key}} -> Key;
        _ -> undefined
    end.

kafka_headers(Msg) ->
    maps:to_list(Msg#broker_message.headers).

%% An error answer still carries `log_start_offset' (-1: not known/irrelevant) so
%% the response shape matches the success case byte for byte.
fetch_error(Partition, Code, LogStart) ->
    {iolist_to_binary(
       [<<Partition:32/signed, Code:16/signed>>,
        <<-1:64/signed>>,                 % high watermark
        <<-1:64/signed>>,                 % last stable offset
        <<LogStart:64/signed>>,
        kafka_codec:nullable_array(fun(X) -> X end, undefined),
        <<-1:32/signed>>,
        kafka_codec:nullable_bytes(undefined)]),
     #{bytes => 0, error => Code}}.

%% K-13 (`isolation.level'): the only wire difference between the two levels is
%% how much the broker promises about transaction stability. This adapter
%% refuses transactions outright (K-02) and every accepted record is already
%% committed, so a `read_committed' (1) read may safely report the high
%% watermark as the last stable offset and an empty aborted list. A
%% `read_uncommitted' (0, or any malformed value) read is promised nothing:
%% LSO `-1' and a null aborted list, exactly Kafka's fill for that level.
last_stable_offset(HighWatermark, 1) -> HighWatermark;
last_stable_offset(_HighWatermark, _Isolation) -> -1.

aborted_transactions(1) -> [];
aborted_transactions(_Isolation) -> undefined.

%%%_* ListOffsets ---------------------------------------------------------

handle_list_offsets(Corr, Body, St) ->
    {_ReplicaId, R1} = kafka_codec:get_int32(Body),
    {_Isolation, R2} = kafka_codec:get_int8(R1),
    {Topics, _R3} = kafka_codec:get_array(fun get_offsets_topic/1, R2),
    Responses =
        [begin
             {Name, Parts} = Topic,
             Encoded = [offsets_partition(Name, P, St) || P <- Parts],
             iolist_to_binary([kafka_codec:string(Name),
                               kafka_codec:array(fun(X) -> X end, Encoded)])
         end || Topic <- Topics],
    BodyOut = iolist_to_binary([<<0:32/signed>>,
                                kafka_codec:array(fun(X) -> X end, Responses)]),
    send_response(Corr, BodyOut, St).

get_offsets_topic(Bin) ->
    {Name, R1} = kafka_codec:get_string(Bin),
    {Parts, R2} = kafka_codec:get_array(fun get_offsets_partition/1, R1),
    {{Name, Parts}, R2}.

get_offsets_partition(Bin) ->
    {Partition, R1} = kafka_codec:get_int32(Bin),
    {_Epoch, R2} = kafka_codec:get_int32(R1),
    {Timestamp, R3} = kafka_codec:get_int64(R2),
    {{Partition, Timestamp}, R3}.

offsets_partition(Topic, {Partition, Timestamp}, St) ->
    case acl_consume_allowed(Topic, St) of
        false ->
            deny_consume(Topic, St),
            iolist_to_binary([<<Partition:32/signed, 29:16/signed>>,
                              <<-1:64/signed>>, <<-1:64/signed>>,
                              <<-1:32/signed>>]);
        true ->
            case Partition >= 0 andalso Partition < partition_count() of
                false ->
                    iolist_to_binary([<<Partition:32/signed, 3:16/signed>>,
                                      <<-1:64/signed>>, <<-1:64/signed>>,
                                      <<-1:32/signed>>]);
                true ->
                    Offset = offset_for_timestamp(Timestamp, Partition,
                                                  destination(Topic),
                                                  St#st.tenant),
                    iolist_to_binary([<<Partition:32/signed, 0:16/signed>>,
                                      <<-1:64/signed>>,
                                      <<Offset:64/signed>>,
                                      <<-1:32/signed>>])
            end
    end.

%% Kafka ListOffsets timestamps: -1 latest, -2 earliest, -3 max timestamp,
%% >= 0 first record at or after the timestamp. `-1'/`-2' answer from the K-08
%% index (O(log n)); `-3'/positive timestamps keep the linear scan -- there is no
%% .timeindex here, and they are not on the consumer poll path. The records
%% already carry `created_at' (set from the produced timestamp).
offset_for_timestamp(Timestamp, Partition, Destination, Tenant) ->
    case Timestamp of
        -2 ->
            %% K-10: the lowest offset a consumer may ask for. Since the prefix
            %% is gone this is no longer 0 -- it is the retention base plus the
            %% `DeleteRecords' floor (design D5).
            logical_start(Partition, Destination);
        -1 ->
            case topic_index_count(Partition, Destination) of
                {ok, Total} -> Total;
                {error, _} -> -1
            end;
        _ ->
            case topic_entries(Partition, Destination, Tenant) of
                {error, _} ->
                    -1;
                {ok, Entries, _Total} ->
                    case Timestamp of
                        -3 -> max_timestamp_offset(Entries);
                        Ts when Ts >= 0 -> first_offset_at_or_after(Entries, Ts);
                        _ -> -1
                    end
            end
    end.

first_offset_at_or_after([], _Ts) ->
    -1;
first_offset_at_or_after([{K, _Abs, Msg} | Rest], Ts) ->
    case Msg#broker_message.created_at >= Ts of
        true -> K;
        false -> first_offset_at_or_after(Rest, Ts)
    end.

max_timestamp_offset([]) ->
    -1;
max_timestamp_offset([{K0, _, M0} | Rest]) ->
    {K, _} = lists:foldl(
               fun({K1, _, M1}, {BestK, BestTs}) ->
                       case M1#broker_message.created_at > BestTs of
                           true -> {K1, M1#broker_message.created_at};
                           false -> {BestK, BestTs}
                       end
               end, {K0, M0#broker_message.created_at}, Rest),
    K.

%%%_* DeleteRecords -------------------------------------------------------

%% @doc DeleteRecords (API 21, v2): advance one destination's logical start.
%%
%% Logical only (K-10 design D4). Nothing is unlinked here: the floor is
%% persisted by `kafka_topic_index' so it survives a restart, and the retention
%% driver is what eventually reclaims the physical prefix, once every topic in
%% the shared partition agrees that the records are gone.
%%
%% `offset = -1' means "up to the high watermark"; a value past the end is
%% clamped to it and a value below the current start is a no-op (the floor is
%% monotone). The response carries the clamped result as the low watermark, the
%% same number ListOffsets -2 and Fetch's `log_start_offset' report.
handle_delete_records(Corr, Body, St) ->
    {Timeout, R1} = kafka_codec:get_int32(Body),
    {Topics, _R2} = kafka_codec:get_array(fun get_delete_records_topic/1, R1),
    %% Kafka's request timeout bounds how long we may wait for a cold index to
    %% finish counting; a shorter deadline just answers retriable-ly.
    Deadline = erlang:monotonic_time(millisecond)
               + max(0, min(Timeout, ?ADMIN_MAX_WAIT_MS)),
    Responses =
        [begin
             {Name, Parts} = Topic,
             Encoded = [delete_records_partition(Name, P, Offset, Deadline, St)
                        || {P, Offset} <- Parts],
             iolist_to_binary([kafka_codec:string(Name),
                               kafka_codec:array(fun(X) -> X end, Encoded)])
         end || Topic <- Topics],
    BodyOut = iolist_to_binary([<<0:32/signed>>,
                                kafka_codec:array(fun(X) -> X end, Responses)]),
    send_response(Corr, BodyOut, St).

get_delete_records_topic(Bin) ->
    {Name, R1} = kafka_codec:get_string(Bin),
    {Parts, R2} = kafka_codec:get_array(fun get_delete_records_partition/1, R1),
    {{Name, Parts}, R2}.

get_delete_records_partition(Bin) ->
    {Partition, R1} = kafka_codec:get_int32(Bin),
    {Offset, R2} = kafka_codec:get_int64(R1),
    {{Partition, Offset}, R2}.

delete_records_partition(Topic, Partition, Offset, Deadline, St) ->
    case delete_records_precheck(Topic, Partition, St) of
        ok ->
            Destination = destination(Topic),
            case set_floor(Partition, Destination, delete_all(Offset), Deadline) of
                {ok, LowWatermark} ->
                    delete_records_entry(Partition, LowWatermark, 0);
                {error, _Reason} ->
                    %% UNKNOWN_SERVER_ERROR: the floor is not durable (or the
                    %% index never caught up), so claiming a new low watermark
                    %% would let a restart resurrect deleted offsets.
                    delete_records_entry(Partition, -1, 2)
            end;
        {error, Code} ->
            delete_records_entry(Partition, -1, Code)
    end.

%% -1 is "everything below the high watermark"; the index clamps it, so passing
%% the int64 maximum is enough and avoids a second count round trip.
delete_all(-1) -> 16#7FFFFFFFFFFFFFFF;
delete_all(Offset) -> Offset.

delete_records_precheck(Topic, Partition, St) ->
    case acl_admin_allowed(Topic, St) of
        false ->
            deny_admin(Topic, St),
            {error, 29};                                  % TOPIC_AUTHORIZATION_FAILED
        true ->
            case Partition >= 0 andalso Partition < partition_count() of
                false ->
                    {error, 3};                           % UNKNOWN_TOPIC_OR_PARTITION
                true ->
                    case topic_index_enabled() of
                        true -> ok;
                        false ->
                            %% The floor lives in the index's durable state file;
                            %% without the index there is nowhere to put it.
                            {error, 2}                        % UNKNOWN_SERVER_ERROR
                    end
            end
    end.

%% A cold index answers `{warming, P}' after one drain chunk and keeps draining
%% in the background. DeleteRecords is an admin call with a client-supplied
%% timeout, so it is the one place where waiting (bounded) is the honest answer.
set_floor(Partition, Destination, Offset, Deadline) ->
    try kafka_topic_index:set_floor(Partition, Destination, Offset) of
        {ok, Low} ->
            {ok, Low};
        {warming, _} ->
            case erlang:monotonic_time(millisecond) < Deadline of
                true ->
                    timer:sleep(50),
                    set_floor(Partition, Destination, Offset, Deadline);
                false ->
                    {error, warming_up}
            end;
        {error, _} = Error ->
            Error
    catch
        exit:_ -> {error, index_unavailable}
    end.

delete_records_entry(Partition, LowWatermark, Code) ->
    iolist_to_binary([<<Partition:32/signed, LowWatermark:64/signed,
                        Code:16/signed>>]).

%%%_* Admin: group introspection (K-11 increment 1) ----------------------

%% @doc ListGroups (API 16, v2): the groups this coordinator knows, for this
%% connection's tenant.
%%
%% v2 has no request fields and no group-state field (v4 adds one), so the
%% answer is the id and the protocol type; DescribeGroups reports the state.
%% The tenant scoping is not visible in the wire format -- it is the same
%% ADR-036 rule the rest of the group surface follows.
handle_list_groups(Corr, _Body, St) ->
    Groups = [G || G <- kafka_group:list_groups(St#st.tenant),
                   acl_group_admin_allowed(maps:get(id, G), St)],
    Entries = [iolist_to_binary([kafka_codec:string(maps:get(id, G)),
                                 kafka_codec:string(maps:get(protocol_type, G))])
               || G <- Groups],
    send_response(Corr, iolist_to_binary(
                          [<<0:32/signed>>,                    % throttle
                           <<0:16/signed>>,                    % error
                           kafka_codec:array(fun(X) -> X end, Entries)]), St).

%% @doc DescribeGroups (API 15, v4): state, member list and member metadata.
%%
%% Members' `member_metadata' is the protocol metadata the member sent at join
%% time, and `member_assignment' is what the leader registered in SyncGroup --
%% both are opaque bytes on the wire and are passed through unchanged. Before
%% SyncGroup completes there is no assignment yet, so the field is left empty
%% rather than invented (Kafka only fills it in the Stable state).
handle_describe_groups(Corr, Body, St) ->
    {Names, R1} = kafka_codec:get_array(fun kafka_codec:get_string/1, Body),
    {_IncludeAuthOps, _R2} = kafka_codec:get_bool(R1),
    Replies = [case acl_group_admin_allowed(Name, St) of
                   true -> kafka_group:describe_groups(St#st.tenant, [Name]);
                   false ->
                       deny_group_admin(Name, St),
                       [{error, 30}]                  % GROUP_AUTHORIZATION_FAILED
               end || Name <- Names],
    Groups = [describe_group_entry(Name, hd(Reply))
              || {Name, Reply} <- lists:zip(Names, Replies)],
    BodyOut = iolist_to_binary([<<0:32/signed>>,
                                kafka_codec:array(fun(X) -> X end, Groups)]),
    send_response(Corr, BodyOut, St).

describe_group_entry(Name, {error, Code}) ->
    iolist_to_binary([<<Code:16/signed>>,
                      kafka_codec:string(Name),
                      kafka_codec:string(<<>>),
                      kafka_codec:string(<<>>),
                      kafka_codec:string(<<>>),
                      kafka_codec:array(fun(X) -> X end, []),
                      <<-2147483648:32/signed>>]);       % authorized ops: unknown
describe_group_entry(_Name, {ok, Group}) ->
    Members = [describe_member_entry(M)
               || M <- maps:get(members, Group)],
    iolist_to_binary([<<0:16/signed>>,
                      kafka_codec:string(maps:get(id, Group)),
                      kafka_codec:string(maps:get(state, Group)),
                      kafka_codec:string(maps:get(protocol_type, Group)),
                      kafka_codec:string(protocol_of(Group)),
                      kafka_codec:array(fun(X) -> X end, Members),
                      <<-2147483648:32/signed>>]).

describe_member_entry(M) ->
    iolist_to_binary([kafka_codec:string(maps:get(id, M)),
                      kafka_codec:nullable_string(maps:get(instance_id, M)),
                      kafka_codec:string(maps:get(client_id, M)),
                      kafka_codec:string(maps:get(client_host, M)),
                      kafka_codec:bytes(maps:get(metadata, M)),
                      kafka_codec:bytes(assignment_of(M))]).

protocol_of(Group) ->
    case maps:get(protocol, Group, undefined) of
        undefined -> <<>>;
        Protocol -> Protocol
    end.

assignment_of(M) ->
    case maps:get(assignment, M, undefined) of
        undefined -> <<>>;
        Assignment -> Assignment
    end.

%%%_* Admin: DescribeConfigs (K-11 increment 1) --------------------------

%% @doc DescribeConfigs (API 32, v1): the topic/group configuration this
%% adapter actually honours.
%%
%% There is no dynamic configuration subsystem here (no `AlterConfigs' yet), so
%% every answer is a static broker-level value: `retention.ms' from the Kafka
%% app env, `cleanup.policy=delete' (compaction is permanently out of scope,
%% K-10 D8), `max.message.bytes', `min.insync.replicas=1' (single replica) and
%% `offsets.retention.minutes' for groups. `config_source = 4' says exactly
%% that: static broker config, not a per-topic override.
handle_describe_configs(Corr, Body, St) ->
    {Resources, _R1} = kafka_codec:get_array(
                         fun get_config_resource/1, Body),
    Results = [describe_configs_resource(Resource, St)
               || Resource <- Resources],
    BodyOut = iolist_to_binary([<<0:32/signed>>,
                                kafka_codec:array(fun(X) -> X end, Results)]),
    send_response(Corr, BodyOut, St).

get_config_resource(Bin) ->
    {Type, R1} = kafka_codec:get_int8(Bin),
    {Name, R2} = kafka_codec:get_string(R1),
    {Keys, R3} = kafka_codec:get_nullable_array(fun kafka_codec:get_string/1, R2),
    {{Type, Name, Keys}, R3}.

describe_configs_resource({2, Name, Keys} = Resource, St) ->
    case acl_admin_allowed(Name, St) of
        false ->
            deny_admin(Name, St),
            configs_error(Resource, 29);                 % TOPIC_AUTHORIZATION_FAILED
        true ->
            configs_ok(Resource, filter_configs(topic_configs(Name), Keys))
    end;
describe_configs_resource({32, Name, Keys} = Resource, St) ->
    %% A group's configuration is the coordinator's retention, not the topic's
    %% (Kafka resource type 32). Nothing is mutated, but describing a group is
    %% still a group-scoped admin read, so it uses the group rule. Kafka answers
    %% defaults for a group that does not exist, so no existence check here.
    case acl_group_admin_allowed(Name, St) of
        false ->
            deny_group_admin(Name, St),
            configs_error(Resource, 30);                 % GROUP_AUTHORIZATION_FAILED
        true ->
            configs_ok(Resource, filter_configs(group_configs(), Keys))
    end;
describe_configs_resource({_Type, _Name, _Keys} = Resource, _St) ->
    %% Broker (4), broker-logger (8) and client-metrics configs are not modelled
    %% at all: an empty answer with INVALID_REQUEST is the honest "I do not have
    %% those".
    configs_error(Resource, 42).

topic_configs(Topic) ->
    [{<<"cleanup.policy">>, <<"delete">>},
     {<<"retention.ms">>, retention_ms_value(Topic)},
     {<<"max.message.bytes">>,
      integer_to_binary(application:get_env(broker_proto_kafka,
                                            max_message_bytes, 1048576))},
     {<<"min.insync.replicas">>, <<"1">>},
     {<<"num.partitions">>,
      integer_to_binary(length(broker_queue:partition_ids()))}].

%% The per-topic override (K-11 AlterConfigs) when the registry has one, and the
%% app-env default otherwise. A registry that is not running simply leaves the
%% default in place.
retention_ms_value(Topic) ->
    Default = integer_to_binary(application:get_env(broker_proto_kafka,
                                                   retention_ms, 0)),
    case kafka_topics:retention_ms(Topic) of
        undefined -> Default;
        Ms -> integer_to_binary(Ms)
    end.

group_configs() ->
    %% Offsets are kept until DeleteGroups removes the group, so there is no
    %% retention window at all -- the field is reported so a client that asks
    %% gets an answer, with the honest "unlimited" encoding Kafka uses.
    [{<<"offsets.retention.minutes">>, <<"-1">>}].

%% `null' configuration_keys means "everything"; a list is a filter and an
%% unknown name is simply absent (Kafka's behaviour, not an error).
filter_configs(Configs, undefined) ->
    Configs;
filter_configs(Configs, Keys) ->
    [C || {Name, _} = C <- Configs, lists:member(Name, Keys)].

configs_ok({Type, Name, _Keys}, Configs) ->
    Encoded = [config_entry(Name0, Value0) || {Name0, Value0} <- Configs],
    iolist_to_binary([<<0:16/signed>>,
                      kafka_codec:nullable_string(undefined),
                      <<Type:8/signed>>,
                      kafka_codec:string(Name),
                      kafka_codec:array(fun(X) -> X end, Encoded)]).

configs_error({Type, Name, _Keys}, Code) ->
    iolist_to_binary([<<Code:16/signed>>,
                      kafka_codec:nullable_string(undefined),
                      <<Type:8/signed>>,
                      kafka_codec:string(Name),
                      kafka_codec:array(fun(X) -> X end, [])]).

%% v1 config entry: name, value, read_only, config_source, is_sensitive,
%% synonyms. Source 4 = STATIC_BROKER_CONFIG (the app env is the only place
%% these values live), and there are no synonyms to report.
config_entry(Name, Value) ->
    iolist_to_binary([kafka_codec:string(Name),
                      kafka_codec:nullable_string(Value),
                      <<0:8>>,                       % read_only = false
                      <<4:8/signed>>,                % STATIC_BROKER_CONFIG
                      <<0:8>>,                       % is_sensitive = false
                      kafka_codec:array(fun synonym_entry/1, [])]).

synonym_entry({Name, Value}) ->
    iolist_to_binary([kafka_codec:string(Name),
                      kafka_codec:nullable_string(Value)]).

%%%_* Write-class Admin (K-11 increment 2) ----------------------------------
%%
%% The five handlers below are the write half of the Admin surface. Their design
%% contract is "bounded honestly by what the shared append-only WAL and the
%% broker-level partition set actually allow" (docs/design/k11-kafka-admin.md):
%%   * CreateTopics registers a name in the durable topic registry. It does NOT
%%     allocate a physical partition -- a Kafka topic is just the destination
%%     `kafka/<name>' routing already accepts, so there is nothing to pre-allocate.
%%   * DeleteTopics unregisters the name (idempotently). It does NOT reclaim the
%%     log: messages already under `kafka/<name>' remain until retention expires
%%     them like any other destination.
%%   * CreatePartitions extends the *view* of the topic (its registered partition
%%     count). It cannot extend the broker's own partition set, which every
%%     protocol shares and which a running broker cannot grow (ADR-011 §11.1).
%%   * DeleteGroups tombstones a group's committed offsets and drops its live
%%     state.
%%   * AlterConfigs writes a per-topic `retention.ms' override into the registry.

%% v0 CreateTopics request: [{name, num_partitions, replication_factor,
%% assignments, configs}], timeout_ms. (validate_only is v1+, so a v0 client
%% never sends it; the adapter honours its absence.)
%% Response: [{name, error_code}] -- no throttle (v2+) and no topic_id (v7+),
%% exactly the v0 shape.
handle_create_topics(Corr, Body, St) ->
    {Topics, R1} = kafka_codec:get_array(fun get_create_topic/1, Body),
    {_Timeout, _R2} = kafka_codec:get_int32(R1),
    Results = [create_topic_result(T, St) || T <- Topics],
    BodyOut = iolist_to_binary([kafka_codec:array(fun(X) -> X end, Results)]),
    send_response(Corr, BodyOut, St).

get_create_topic(Bin) ->
    {Name, R1} = kafka_codec:get_string(Bin),
    {NumParts, R2} = kafka_codec:get_int32(R1),
    {RF, R3} = kafka_codec:get_int16(R2),
    {Assignments, R4} = kafka_codec:get_array(fun get_replica_assignment/1, R3),
    {Configs, _R5} = kafka_codec:get_array(fun get_config/1, R4),
    {{Name, NumParts, RF, Assignments, Configs}, _R5}.

%% v0 CreateTopics assignment: {partition_index, [broker_ids]}.
get_replica_assignment(Bin) ->
    {Part, R1} = kafka_codec:get_int32(Bin),
    {Brokers, _R2} = kafka_codec:get_array(fun kafka_codec:get_int32/1, R1),
    {{Part, Brokers}, _R2}.

%% A v0 config in a CreateTopics request: {name, value}.
get_config(Bin) ->
    {Name, R1} = kafka_codec:get_string(Bin),
    {Value, _R2} = kafka_codec:get_nullable_string(R1),
    {{Name, Value}, _R2}.

create_topic_result({Name, NumParts, RF, Assignments, Configs}, St) ->
    ErrorCode = create_topic_error(Name, NumParts, RF, Assignments, St),
    case ErrorCode of
        0 ->
            %% One registration, here: `create_topic_error' only looks the name
            %% up, so a success is the single point where the name enters the
            %% registry (with its CreateTopics retention.ms, if any).
            _ = kafka_topics:register(Name, #{retention_ms =>
                                                  topic_retention(Configs)}),
            ok;
        _ ->
            ok
    end,
    %% v0 response order is name, then error_code (Kafka's CreateTopics v0).
    iolist_to_binary([kafka_codec:string(Name),
                      <<ErrorCode:16/signed>>]).

%% The validation ladder, in the order a Java client expects it. Everything that
%% is not a name problem is a hard error, because this adapter cannot honour it.
create_topic_error(Name, NumParts, RF, Assignments, St) ->
    case valid_create_name(Name) of
        false ->
            42;                              % INVALID_REQUEST: bad topic name
        true ->
            case acl_admin_allowed(Name, St) of
                false ->
                    deny_admin(Name, St),
                    29;                      % TOPIC_AUTHORIZATION_FAILED
                true ->
                    ladder([{NumParts =< 0, 37},          % INVALID_PARTITIONS
                            {RF =:= 0, 39},                % INVALID_REPLICA_ASSIGNMENT
                            {RF =/= 1, 38},                % INVALID_REPLICATION_FACTOR
                            {Assignments =/= [], 39},      % manual assignment unsupported
                            {kafka_topics:lookup(Name) =/= error, 36}],  % TOPIC_ALREADY_EXISTS
                           0)
            end
    end.

%% Extract the retention.ms config value from a CreateTopics config list, if any.
topic_retention(Configs) ->
    case lists:keyfind(<<"retention.ms">>, 1, Configs) of
        {<<"retention.ms">>, V} when is_binary(V) ->
            case parse_ms(V) of
                {ok, Ms} -> Ms;
                error -> undefined
            end;
        _ ->
            undefined
    end.

valid_create_name(<<>>) ->
    false;
valid_create_name(Name) when is_binary(Name), byte_size(Name) =< 249 ->
    no_bad_bytes(Name);
valid_create_name(_) ->
    false.

no_bad_bytes(<<>>) ->
    true;
no_bad_bytes(<<C, _/binary>>) when C =< 32; C =:= 127 ->
    false;
no_bad_bytes(<<_, Rest/binary>>) ->
    no_bad_bytes(Rest).

%% v0 DeleteTopics request: [names], timeout_ms. Response: [{name, error_code}]
%% -- no throttle (v1+). Idempotent: an unknown name is not an error.
handle_delete_topics(Corr, Body, St) ->
    {Names, R1} = kafka_codec:get_array(fun kafka_codec:get_string/1, Body),
    {_Timeout, _R2} = kafka_codec:get_int32(R1),
    Results = [delete_topic_result(Name, St) || Name <- Names],
    BodyOut = iolist_to_binary([kafka_codec:array(fun(X) -> X end, Results)]),
    send_response(Corr, BodyOut, St).

delete_topic_result(Name, St) ->
    %% Authorization is answered per-name; a denied name is refused but the
    %% deletion of any allowed names still proceeds (the client gets one error
    %% per name).
    Code = case acl_admin_allowed(Name, St) of
               false ->
                   deny_admin(Name, St),
                   29;                              % TOPIC_AUTHORIZATION_FAILED
               true ->
                   _ = kafka_topics:delete(Name),
                   0
           end,
    iolist_to_binary([kafka_codec:string(Name), <<Code:16/signed>>]).

%% v0 CreatePartitions request: [{name, count, assignments: nullable
%% [{broker_ids}]}], timeout_ms, validate_only. Response: throttle,
%% [{name, error_code, error_message}] (all three are v0 in this API).
handle_create_partitions(Corr, Body, St) ->
    {Topics, R1} = kafka_codec:get_array(fun get_create_partitions/1, Body),
    {_Timeout, R2} = kafka_codec:get_int32(R1),
    {_ValidateOnly, _R3} = kafka_codec:get_bool(R2),
    Results = [create_partitions_result(T, St) || T <- Topics],
    BodyOut = iolist_to_binary([<<0:32/signed>>,
                                kafka_codec:array(fun(X) -> X end, Results)]),
    send_response(Corr, BodyOut, St).

get_create_partitions(Bin) ->
    {Name, R1} = kafka_codec:get_string(Bin),
    {Count, R2} = kafka_codec:get_int32(R1),
    {Assignments, _R3} = kafka_codec:get_nullable_array(
                           fun get_partition_assignment/1, R2),
    {{Name, Count, Assignments}, _R3}.

%% A v0 CreatePartitions assignment is just the broker id list.
get_partition_assignment(Bin) ->
    {Brokers, _R1} = kafka_codec:get_array(fun kafka_codec:get_int32/1, Bin),
    {Brokers, _R1}.

create_partitions_result({Name, Count, Assignments}, St) ->
    Code = create_partitions_error(Name, Count, Assignments, St),
    iolist_to_binary([kafka_codec:string(Name),
                      <<Code:16/signed>>,
                      kafka_codec:nullable_string(undefined)]).

create_partitions_error(Name, Count, Assignments, St) ->
    case acl_admin_allowed(Name, St) of
        false ->
            deny_admin(Name, St),
            29;                                  % TOPIC_AUTHORIZATION_FAILED
        true ->
            ladder([{Count =< 0, 37},                       % INVALID_PARTITIONS
                    {Assignments =/= undefined andalso Assignments =/= [], 39},
                    {kafka_topics:lookup(Name) =:= error, 3}],  % UNKNOWN_TOPIC_ID
                   0)
    end.

%% v0 DeleteGroups request: [group_ids]. Response: throttle,
%% [{group_id, error_code}].
handle_delete_groups(Corr, Body, St) ->
    {Groups, _R1} = kafka_codec:get_array(fun kafka_codec:get_string/1, Body),
    Results = [delete_group_result(G, St) || G <- Groups],
    BodyOut = iolist_to_binary([<<0:32/signed>>,
                                kafka_codec:array(fun(X) -> X end, Results)]),
    send_response(Corr, BodyOut, St).

delete_group_result(Group, St) ->
    %% Group-scoped admin uses the group ACL destination (the group name), not
    %% the topic `kafka/<name>' pattern, so a topic grant cannot double as a
    %% group grant (K-11 increment 1).
    Code = case acl_group_admin_allowed(Group, St) of
               false ->
                   deny_group_admin(Group, St),
                   30;                              % GROUP_AUTHORIZATION_FAILED
               true ->
                   case kafka_group:delete_group(St#st.tenant, Group) of
                       ok -> 0;
                       {error, ErrorCode} -> ErrorCode
                   end
           end,
    iolist_to_binary([kafka_codec:string(Group), <<Code:16/signed>>]).

%% v0 AlterConfigs request: [{resource_type, resource_name, [{name, value}]}],
%% validate_only. (No per-config `op' in v0: a null value means delete.)
%% Response: throttle, [{error_code, error_message, resource_type,
%% resource_name}] -- the v0 response carries no config list.
handle_alter_configs(Corr, Body, St) ->
    {Resources, R1} = kafka_codec:get_array(fun get_alter_resource/1, Body),
    {_ValidateOnly, _R2} = kafka_codec:get_bool(R1),
    Results = [alter_resource_result(R, St) || R <- Resources],
    BodyOut = iolist_to_binary([<<0:32/signed>>,
                                kafka_codec:array(fun(X) -> X end, Results)]),
    send_response(Corr, BodyOut, St).

get_alter_resource(Bin) ->
    {Type, R1} = kafka_codec:get_int8(Bin),
    {Name, R2} = kafka_codec:get_string(R1),
    {Configs, _R3} = kafka_codec:get_array(fun get_alter_config/1, R2),
    {{Type, Name, Configs}, _R3}.

%% A v0 alter config: {name, value} (value null = delete).
get_alter_config(Bin) ->
    {Name, R1} = kafka_codec:get_string(Bin),
    {Value, _R2} = kafka_codec:get_nullable_string(R1),
    {{Name, Value}, _R2}.

alter_resource_result({Type, Name, Configs}, St) ->
    case {Type, Name} of
        {2, Topic} ->
            alter_topic_result(Topic, Configs, St);
        {32, Group} ->
            alter_group_result(Group, Configs, St);
        _ ->
            %% A resource type this adapter does not model: INVALID_REQUEST.
            alter_error(42, Type, Name)
    end.

alter_topic_result(Topic, Configs, St) ->
    case acl_admin_allowed(Topic, St) of
        false ->
            deny_admin(Topic, St),
            alter_error(29, 2, Topic);
        true ->
            case apply_topic_configs(Topic, Configs) of
                ok -> alter_error(0, 2, Topic);
                {error, Code} -> alter_error(Code, 2, Topic)
            end
    end.

%% Apply a set of alter configs to a topic. Only `retention.ms' is honoured;
%% every other key is INVALID_CONFIG (40) because the broker has no such knob.
%% A null value deletes the override; a value sets it.
apply_topic_configs(_Topic, []) ->
    ok;
apply_topic_configs(Topic, [{Name, Value} | Rest]) ->
    case Name of
        <<"retention.ms">> ->
            Applied = case Value of
                          undefined -> kafka_topics:set_retention(Topic, undefined);
                          _ ->
                              case parse_ms(Value) of
                                  {ok, Ms} -> kafka_topics:set_retention(Topic, Ms);
                                  error -> {error, 40}
                              end
                      end,
            case Applied of
                ok -> apply_topic_configs(Topic, Rest);
                {error, not_found} -> {error, 3};      % UNKNOWN_TOPIC_ID
                {error, _} -> {error, 40}
            end;
        _ ->
            %% This adapter honours no other topic config key.
            {error, 40}
    end.

alter_group_result(Group, Configs, St) ->
    case acl_group_admin_allowed(Group, St) of
        false ->
            deny_group_admin(Group, St),
            alter_error(30, 32, Group);
        true ->
            %% This adapter honours no group config key; an empty set is a no-op
            %% success, anything else is INVALID_CONFIG (40).
            case Configs of
                [] -> alter_error(0, 32, Group);
                _ -> alter_error(40, 32, Group)
            end
    end.

parse_ms(undefined) ->
    error;
parse_ms(V) when is_binary(V) ->
    try list_to_integer(binary_to_list(V)) of
        Ms when Ms > 0 -> {ok, Ms};
        _ -> error
    catch
        error:badarg -> error
    end.

%% v0 AlterConfigs response entry: error_code, error_message, resource_type,
%% resource_name. No config list.
alter_error(Code, Type, Name) ->
    iolist_to_binary([<<Code:16/signed>>,
                      kafka_codec:nullable_string(undefined),
                      <<Type:8/signed>>,
                      kafka_codec:string(Name)]).

%% Evaluate a ladder of guard/error pairs: `ladder([{Guard, Err}, ...], Default)'.
ladder([], Default) ->
    Default;
ladder([{Guard, Err} | Rest], Default) ->
    case Guard of
        true -> Err;
        false -> ladder(Rest, Default)
    end.

%%%_* FindCoordinator -----------------------------------------------------

handle_find_coordinator(Corr, Body, St) ->
    {_Key, R1} = kafka_codec:get_string(Body),
    {_KeyType, _R2} = kafka_codec:get_int8(R1),
    BodyOut = iolist_to_binary([<<0:32/signed>>,
                                <<0:16/signed>>,
                                kafka_codec:nullable_string(undefined),
                                <<?NODE_ID:32/signed>>,
                                kafka_codec:string(?HOST),
                                <<(St#st.port):32/signed>>]),
    send_response(Corr, BodyOut, St).

%%%_* Group protocol ------------------------------------------------------

handle_join_group(Corr, Body, St) ->
    {Group, R1} = kafka_codec:get_string(Body),
    {SessionMs, R2} = kafka_codec:get_int32(R1),
    {RebalanceMs, R3} = kafka_codec:get_int32(R2),
    {MemberId, R4} = kafka_codec:get_string(R3),
    {InstanceId, R5} = kafka_codec:get_nullable_string(R4),
    {ProtocolType, R6} = kafka_codec:get_string(R5),
    {Protocols, _R7} = kafka_codec:get_array(fun get_protocol/1, R6),
    ClientInfo = #{client_id => client_id_of(St),
                   client_host => client_host(St)},
    case kafka_group:join(St#st.tenant, Group, MemberId, InstanceId, ProtocolType,
                          Protocols, SessionMs, RebalanceMs, ClientInfo) of
        {ok, Reply} ->
            BodyOut = join_response(0, Reply),
            {noreply, send_noreply(Corr, BodyOut, remember_group(Group, Reply, St))};
        {error, Code} ->
            %% No assignor in common: answer INCONSISTENT_GROUP_PROTOCOL for
            %% every member; kafka-clients surfaces it instead of assigning
            %% partitions nobody can consume.
            BodyOut = iolist_to_binary(
                        [<<0:32/signed>>, <<Code:16/signed>>,
                         <<-1:32/signed>>,
                         kafka_codec:string(<<>>),
                         kafka_codec:string(<<>>),
                         kafka_codec:string(<<>>),
                         kafka_codec:array(fun(X) -> X end, [])]),
            send_response(Corr, BodyOut, St);
        {error, Code, NewMemberId} ->
            BodyOut = iolist_to_binary(
                        [<<0:32/signed>>, <<Code:16/signed>>,
                         <<-1:32/signed>>,
                         %% JoinGroup v5's protocolName is non-nullable even on
                         %% the MEMBER_ID_REQUIRED error, so send "".
                         kafka_codec:string(<<>>),
                         kafka_codec:string(<<>>),
                         kafka_codec:string(NewMemberId),
                         kafka_codec:array(fun(X) -> X end, [])]),
            send_response(Corr, BodyOut, St)
    end.

get_protocol(Bin) ->
    {Name, R1} = kafka_codec:get_string(Bin),
    {Metadata, R2} = kafka_codec:get_bytes(R1),
    {{Name, Metadata}, R2}.

%% K-11: the two member fields DescribeGroups reports besides the id. Both are
%% informational; a missing one is an empty string, which is what Kafka sends.
client_id_of(#st{client_id = undefined}) -> <<>>;
client_id_of(#st{client_id = ClientId}) -> ClientId.

client_host(#st{transport = Transport, socket = Socket}) ->
    try Transport:peername(Socket) of
        {ok, {Ip, Port}} ->
            iolist_to_binary([inet:ntoa(Ip), ":", integer_to_list(Port)]);
        _ ->
            <<>>
    catch
        _:_ -> <<>>
    end.

join_response(ErrorCode, Reply) ->
    Members = maps:get(members, Reply, []),
    MemberEntries =
        [iolist_to_binary([kafka_codec:string(Id),
                           kafka_codec:nullable_string(Instance),
                           kafka_codec:bytes(Meta)])
         || {Id, Instance, Meta} <- Members],
    iolist_to_binary(
      [<<0:32/signed>>,
       <<ErrorCode:16/signed>>,
       <<(maps:get(generation, Reply, 0)):32/signed>>,
       kafka_codec:string(maps:get(protocol, Reply, <<"range">>)),
       kafka_codec:string(maps:get(leader, Reply, <<>>)),
       kafka_codec:string(maps:get(member_id, Reply, <<>>)),
       kafka_codec:array(fun(X) -> X end, MemberEntries)]).

remember_group(Group, Reply, #st{groups = Groups} = St) ->
    St#st{groups = Groups#{Group => maps:get(member_id, Reply, <<>>)}}.

handle_sync_group(Corr, Body, St) ->
    {Group, R1} = kafka_codec:get_string(Body),
    {Generation, R2} = kafka_codec:get_int32(R1),
    {MemberId, R3} = kafka_codec:get_string(R2),
    {_InstanceId, R4} = kafka_codec:get_nullable_string(R3),
    {Assignments, _R5} = kafka_codec:get_array(fun get_assignment/1, R4),
    Key = {St#st.tenant, Group, MemberId, Generation},
    %% Every SyncGroup supersedes this member's previous request, including
    %% requests that complete or fail without registering a new correlation.
    St1 = clear_pending_sync(Group, MemberId, St),
    case kafka_group:sync(St1#st.tenant, Group, Generation, MemberId, Assignments) of
        {ok, Assignment} ->
            BodyOut = iolist_to_binary([<<0:32/signed>>, <<0:16/signed>>,
                                        kafka_codec:bytes(Assignment)]),
            send_response(Corr, BodyOut, St1);
        {wait, _} ->
            {noreply, St1#st{groups = (St1#st.groups)#{Group => MemberId},
                             pending_sync = (St1#st.pending_sync)#{Key => Corr}}};
        {error, Code} ->
            BodyOut = iolist_to_binary([<<0:32/signed>>, <<Code:16/signed>>,
                                        kafka_codec:bytes(<<>>)]),
            send_response(Corr, BodyOut, St1)
    end.

clear_pending_sync(Group, MemberId, #st{tenant = Tenant,
                                       pending_sync = Pending} = St) ->
    Remaining = maps:filter(
                  fun({T, G, M, _}, _Value) ->
                          not (T =:= Tenant andalso
                               G =:= Group andalso M =:= MemberId)
                  end, Pending),
    St#st{pending_sync = Remaining}.

%% Success carries the member's assignment bytes. K-12: a fenced static member
%% carries `{error, Code}' and gets the empty-assignment error shape, exactly
%% like the synchronous `{error, _}' path in `handle_sync_group/3'.
sync_result_body({error, Code}) ->
    iolist_to_binary([<<0:32/signed>>, <<Code:16/signed>>,
                      kafka_codec:bytes(<<>>)]);
sync_result_body(Assignment) when is_binary(Assignment) ->
    iolist_to_binary([<<0:32/signed>>, <<0:16/signed>>,
                      kafka_codec:bytes(Assignment)]).

get_assignment(Bin) ->
    {MemberId, R1} = kafka_codec:get_string(Bin),
    {Assignment, R2} = kafka_codec:get_bytes(R1),
    {{MemberId, Assignment}, R2}.

handle_heartbeat(Corr, Body, St) ->
    {Group, R1} = kafka_codec:get_string(Body),
    {Generation, R2} = kafka_codec:get_int32(R1),
    {MemberId, _R3} = kafka_codec:get_string(R2),
    Code = case kafka_group:heartbeat(St#st.tenant, Group, Generation, MemberId) of
               {ok, _} -> 0;
               {error, C} -> C
           end,
    send_response(Corr, iolist_to_binary([<<0:32/signed>>, <<Code:16/signed>>]), St).

%% LeaveGroup v2 (and v0/v1, which share its request shape): the client names
%% itself and the reply is throttle time plus the bare error code. v3+ adds the
%% per-member results, so sharing the v3 encoder here would shift every field
%% after the error code.
handle_leave_group(2, Corr, Body, St) ->
    {Group, R1} = kafka_codec:get_string(Body),
    {MemberId, _R2} = kafka_codec:get_string(R1),
    kafka_group:leave(St#st.tenant, Group, MemberId),
    send_response(Corr, <<0:32/signed, 0:16/signed>>,
                  St#st{groups = maps:remove(Group, St#st.groups)});
handle_leave_group(3, Corr, Body, St) ->
    {Group, R1} = kafka_codec:get_string(Body),
    {Members, _R2} = kafka_codec:get_array(fun get_leave_member/1, R1),
    Results =
        [begin
             kafka_group:leave(St#st.tenant, Group, MemberId),
             iolist_to_binary([kafka_codec:string(MemberId),
                               kafka_codec:nullable_string(Instance),
                               <<0:16/signed>>])
         end || {MemberId, Instance} <- Members],
    BodyOut = iolist_to_binary([<<0:32/signed>>, <<0:16/signed>>,
                                kafka_codec:array(fun(X) -> X end, Results)]),
    send_response(Corr, BodyOut, St#st{groups = maps:remove(Group, St#st.groups)}).

get_leave_member(Bin) ->
    {MemberId, R1} = kafka_codec:get_string(Bin),
    {InstanceId, R2} = kafka_codec:get_nullable_string(R1),
    {{MemberId, InstanceId}, R2}.

handle_offset_commit(Corr, Body, St) ->
    {Group, R1} = kafka_codec:get_string(Body),
    {Generation, R2} = kafka_codec:get_int32(R1),
    {MemberId, R3} = kafka_codec:get_string(R2),
    {_InstanceId, R4} = kafka_codec:get_nullable_string(R3),
    {Topics, _R5} = kafka_codec:get_array(fun get_commit_topic/1, R4),
    %% Decide once per topic: the same decision must govern both the mutation
    %% and its response, even if the ACL is revoked while commit/5 is running.
    Decisions = [{Topic, Parts, acl_consume_allowed(Topic, St)}
                 || {Topic, Parts} <- Topics],
    lists:foreach(fun({Topic, _Parts, false}) -> deny_consume(Topic, St);
                     (_) -> ok
                  end, Decisions),
    Offsets = [{Topic, Partition, Offset, Meta}
               || {Topic, Parts, true} <- Decisions,
                  {Partition, Offset, Meta} <- Parts],
    CommitResult = kafka_group:commit(St#st.tenant, Group, Generation, MemberId,
                                      Offsets),
    CommitCode = case CommitResult of
                     ok -> 0;
                     {error, ErrCode} -> ErrCode
                 end,
    Responses =
        [iolist_to_binary(
           [kafka_codec:string(Topic),
            kafka_codec:array(
              fun({Partition, _Offset, _Meta}) ->
                      Code = case Allowed of true -> CommitCode; false -> 29 end,
                      <<Partition:32/signed, Code:16/signed>>
              end, Parts)])
         || {Topic, Parts, Allowed} <- Decisions],
    BodyOut = iolist_to_binary([<<0:32/signed>>,
                                kafka_codec:array(fun(X) -> X end, Responses)]),
    send_response(Corr, BodyOut, St).

get_commit_topic(Bin) ->
    {Name, R1} = kafka_codec:get_string(Bin),
    {Parts, R2} = kafka_codec:get_array(fun get_commit_partition/1, R1),
    {{Name, Parts}, R2}.

get_commit_partition(Bin) ->
    {Partition, R1} = kafka_codec:get_int32(Bin),
    {Offset, R2} = kafka_codec:get_int64(R1),
    {_LeaderEpoch, R3} = kafka_codec:get_int32(R2),
    {Meta, R4} = kafka_codec:get_nullable_string(R3),
    {{Partition, Offset, case Meta of undefined -> <<>>; _ -> Meta end}, R4}.

handle_offset_fetch(Corr, Body, St) ->
    {Group, R1} = kafka_codec:get_string(Body),
    {Topics, _R2} = kafka_codec:get_nullable_array(fun get_fetch_offsets_topic/1, R1),
    {Result, Denied} =
        case Topics of
            undefined ->
                All = kafka_group:fetch_offsets(St#st.tenant, Group, all),
                Names = lists:usort([Topic || {Topic, _, _, _} <- All]),
                {Allowed, Rejected} =
                    allowed_offset_topics([{Name, []} || Name <- Names], St),
                AllowedNames = [Name || {Name, _} <- Allowed],
                lists:foreach(fun(Topic) -> deny_consume(Topic, St) end,
                              Rejected),
                {[Entry || {Topic, _, _, _} = Entry <- All,
                           lists:member(Topic, AllowedNames)], []};
            _ ->
                {Allowed, Rejected} = allowed_offset_topics(Topics, St),
                lists:foreach(fun(Topic) -> deny_consume(Topic, St) end, Rejected),
                {kafka_group:fetch_offsets(St#st.tenant, Group, Allowed), Rejected}
        end,
    Grouped = group_offsets(Result),
    TopicNames = maps:keys(Grouped) ++ Denied,
    Responses =
        [begin
             Parts = case maps:find(Topic, Grouped) of
                         {ok, Entries} -> Entries;
                         error -> [{P, -1, <<>>} || {T, Ps} <- Topics, T =:= Topic,
                                                     P <- Ps]
                     end,
             iolist_to_binary(
               [kafka_codec:string(Topic),
                kafka_codec:array(
                  fun({Partition, Offset, Meta}) ->
                          Code = case lists:member(Topic, Denied) of
                                     true -> 29;
                                     false -> 0
                                 end,
                          iolist_to_binary(
                            [<<Partition:32/signed>>,
                             <<Offset:64/signed>>,
                             <<-1:32/signed>>,
                             kafka_codec:nullable_string(Meta),
                             <<Code:16/signed>>])
                  end, Parts)])
         end || Topic <- TopicNames],
    BodyOut = iolist_to_binary([<<0:32/signed>>,
                                kafka_codec:array(fun(X) -> X end, Responses),
                                <<0:16/signed>>]),
    send_response(Corr, BodyOut, St).

get_fetch_offsets_topic(Bin) ->
    {Name, R1} = kafka_codec:get_string(Bin),
    {Parts, R2} = kafka_codec:get_array(fun kafka_codec:get_int32/1, R1),
    {{Name, Parts}, R2}.

allowed_offset_topics(Topics, St) ->
    lists:foldl(
      fun({Topic, Parts}, {Allowed, Denied}) ->
              case acl_consume_allowed(Topic, St) of
                  true -> {[{Topic, Parts} | Allowed], Denied};
                  false -> {Allowed, [Topic | Denied]}
              end
      end, {[], []}, Topics).

group_offsets(Entries) ->
    lists:foldl(
      fun({Topic, Partition, Offset, Meta}, Acc) ->
              Parts = maps:get(Topic, Acc, []),
              Acc#{Topic => [{Partition, Offset, Meta} | Parts]}
      end, #{}, Entries).

%%%_* InitProducerId ------------------------------------------------------

handle_init_producer_id(Corr, Body, St) ->
    {TransactionalId, R1} = kafka_codec:get_nullable_string(Body),
    {_Timeout, _R2} = kafka_codec:get_int32(R1),
    case TransactionalId of
        undefined ->
            BodyOut = iolist_to_binary([<<0:32/signed>>, <<0:16/signed>>,
                                        <<(St#st.producer_id):64/signed>>,
                                        <<0:16/signed>>]),
            send_response(Corr, BodyOut, St#st{producer_id = St#st.producer_id + 1});
        _ ->
            %% Transactions are not implemented (see docs/protocol-compatibility.md
            %% §4.8 limitations). Refuse a transactional producer with
            %% INVALID_TXN_STATE (48) rather than handing back a producer id and
            %% letting the client believe EOS is available.
            BodyOut = iolist_to_binary([<<0:32/signed>>, <<48:16/signed>>,
                                        <<-1:64/signed>>, <<-1:16/signed>>]),
            send_response(Corr, BodyOut, St)
    end.

%%%_* Helpers -------------------------------------------------------------

destination(Topic) -> <<"kafka/", Topic/binary>>.

partition_count() ->
    length(broker_queue:partition_ids()).

route_refs(Destination, St) ->
    case broker_router:env() of
        {ok, Env} ->
            Backend = application:get_env(broker_router, backend, broker_router_hash),
            Ctx = #route_ctx{tenant_id = St#st.tenant, publisher = <<"kafka">>,
                             reliability = fsync},
            case Backend:route(Destination, Ctx, Env) of
                {ok, [{_Partition, Refs}]} -> Refs;
                _ -> []
            end;
        {error, _} ->
            []
    end.

message_id() ->
    <<(integer_to_binary(erlang:unique_integer([positive, monotonic])))/binary>>.

send_response(Corr, Body, St) ->
    Payload = <<Corr:32/signed, Body/binary>>,
    Frame = <<(byte_size(Payload)):32/signed, Payload/binary>>,
    _ = raw_send(Frame, St),
    {noreply, St}.

%% S12-B (ADR-032 D7): the node-level gate, asked once per connection.
admit(#st{admission = Lease} = St) when Lease =/= undefined ->
    {ok, St};
admit(St) ->
    case broker_admission:try_acquire() of
        {rejected, Why} ->
            logger:warning("kafka: connection refused by admission gate: ~p",
                           [Why]),
            {error, St};
        Lease ->
            {ok, St#st{admission = Lease}}
    end.

send_noreply(Corr, Body, St) ->
    {noreply, St1} = send_response(Corr, Body, St),
    St1.

raw_send(_Data, #st{socket = undefined}) -> ok;
raw_send(Data, #st{transport = T, socket = S}) -> T:send(S, Data).

set_active(#st{transport = T, socket = S}) ->
    T:setopts(S, [{active, once}]).
