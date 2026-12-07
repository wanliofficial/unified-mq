%% @doc Map a decoded attachment chunk onto a `#broker_message{}' and publish it
%% through the broker kernel seam.
%%
%% Same shape as `jt32960_publish.erl':
%% `broker_event:apply_policy/2' -> for each target partition
%% `broker_queue:append/3' -> `broker_subscription:dispatch/2'.
%% destination = `<prefix>/<file-name>'; the chunk's `offset' and `length' ride
%% in `proto_meta' so a consumer can reassemble the file from the parts.
-module(jtactive_publish).
-export([publish/1, message/1, destination/1]).

-include_lib("broker_core/include/broker_message.hrl").
-include_lib("broker_router/include/broker_router.hrl").

-spec destination(jtactive_codec:packet()) -> binary().
destination(Packet) ->
    Prefix = application:get_env(broker_proto_jtactive, destination_prefix,
                                 <<"jtactive">>),
    Name = file_or_unknown(maps:get(file_name_trimmed, Packet, <<>>)),
    <<Prefix/binary, "/", Name/binary>>.

-spec message(jtactive_codec:packet()) -> #broker_message{}.
message(Packet) ->
    Meta = #{client => <<"jtactive">>,
             file_name => maps:get(file_name_trimmed, Packet, <<>>),
             file_name_raw => maps:get(file_name, Packet, <<>>),
             offset => maps:get(offset, Packet, undefined),
             length => maps:get(length, Packet, undefined)},
    #broker_message{
        message_id = crypto:strong_rand_bytes(16),
        tenant_id = tenant(),
        destination = destination(Packet),
        partition_id = 0,
        payload = maps:get(body, Packet),
        payload_encoding = binary,
        headers = #{},
        proto_meta = Meta,
        persistence = durable,
        reliability = broker_queue:reliability(),
        created_at = erlang:system_time(millisecond),
        expires_at = undefined,
        event = undefined}.

-spec publish(jtactive_codec:packet()) -> ok | {error, term()}.
publish(Packet) ->
    Msg = message(Packet),
    case broker_event:apply_policy(Msg) of
        {ok, Accepted} -> dispatch(Accepted);
        {error, Reason} -> {error, {event_policy, Reason}}
    end.

dispatch(Msg) ->
    try
        {ok, Env} = broker_router:env(),
        Ctx = #route_ctx{tenant_id = Msg#broker_message.tenant_id,
                         publisher = <<"jtactive">>,
                         reliability = Msg#broker_message.reliability},
        {ok, Routes} = broker_router_hash:route(
                         Msg#broker_message.destination, Ctx, Env),
        dispatch_partitions(Routes, Msg)
    catch
        Class:Reason:Stack ->
            logger:warning("jtactive publish failed ~p:~p ~p",
                           [Class, Reason, Stack]),
            {error, {crash, Reason}}
    end.

dispatch_partitions([], _Msg) -> ok;
dispatch_partitions([{Partition, Refs} | Rest], Msg0) ->
    Msg = Msg0#broker_message{partition_id = Partition},
    case broker_queue:append(Partition, Msg, Msg#broker_message.reliability) of
        {ok, Offset} ->
            _ = try broker_subscription:dispatch(Refs, {Partition, Offset, Msg})
                catch _:_ -> ok
                end,
            dispatch_partitions(Rest, Msg0);
        {error, Reason} ->
            {error, {append, Reason}}
    end.

tenant() ->
    case application:get_env(broker_proto_jtactive, tenant_id, undefined) of
        undefined -> broker_security:default_tenant();
        T -> T
    end.

file_or_unknown(<<>>) -> <<"unknown">>;
file_or_unknown(Name) -> Name.
